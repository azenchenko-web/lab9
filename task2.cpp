#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include "ThreadPool.hpp"

constexpr std::size_t RECORDS = 500000;
constexpr std::size_t BATCH_SIZE = 5000;
constexpr int HASH_ROUNDS = 300;
const std::string LOG_FILE = "server.log";

struct LogRecord {
    std::string_view ip;
    std::string_view url;
    int status = 0;
    int ms = 0;
};

struct Stats {
    std::uint64_t total = 0;
    std::uint64_t errors5xx = 0;
    std::uint64_t total_ms = 0;
    std::uint64_t checksum = 0;
    std::unordered_map<std::string, std::uint64_t> ip_freq;
    std::unordered_map<std::string, std::uint64_t> url_freq;

    // Фаза Reduce: об'єднання часткових результатів
    void merge(const Stats &other) {
        total += other.total;
        errors5xx += other.errors5xx;
        total_ms += other.total_ms;
        checksum += other.checksum;
        for (const auto &[key, value] : other.ip_freq) {
            ip_freq[key] += value;
        }
        for (const auto &[key, value] : other.url_freq) {
            url_freq[key] += value;
        }
    }

    bool operator==(const Stats &) const = default;
};

// ---------- Генерація файлу логів ----------
static void generate_log_file(const std::string &path, std::size_t records) {
    static const char *ips[] = {"192.168.1.14", "10.0.0.85", "172.16.4.12", "192.168.1.99",
                                "10.0.0.103", "185.23.14.9", "91.204.12.3", "45.67.89.11",
                                "203.0.113.7", "198.51.100.23"};
    static const char *methods[] = {"GET", "POST", "PUT", "DELETE"};
    static const char *urls[] = {"/api/v1/products", "/api/v1/login", "/api/v1/orders",
                                 "/api/v1/cart", "/api/v1/search?q=laptop", "/api/v1/profile",
                                 "/api/v1/payments", "/api/v1/recommendations"};
    static const int codes[] = {200, 200, 200, 201, 401, 404, 500, 502, 503};

    std::mt19937 rng(12345);
    std::ofstream out(path);
    for (std::size_t i = 0; i < records; ++i) {
        int total_sec = 10 * 3600 + static_cast<int>(i / 3);
        int day = 19 + total_sec / 86400;
        int rem = total_sec % 86400;
        char ts[32];
        std::snprintf(ts, sizeof(ts), "2026-11-%02dT%02d:%02d:%02d", day, rem / 3600,
                      (rem % 3600) / 60, rem % 60);
        out << ips[rng() % 10] << " [" << ts << "] \"" << methods[rng() % 4] << ' '
            << urls[rng() % 8] << " HTTP/1.1\" " << codes[rng() % 9] << ' '
            << (10 + rng() % 600) << "ms\n";
    }
}

// ---------- Розбір рядка логу ----------
static bool parse_line(std::string_view line, LogRecord &rec) {
    std::size_t sp = line.find(' ');
    if (sp == std::string_view::npos) {
        return false;
    }
    rec.ip = line.substr(0, sp);

    std::size_t q1 = line.find('"', sp);
    if (q1 == std::string_view::npos) {
        return false;
    }
    std::size_t q2 = line.find('"', q1 + 1);
    if (q2 == std::string_view::npos) {
        return false;
    }

    std::string_view request = line.substr(q1 + 1, q2 - q1 - 1); // GET /url HTTP/1.1
    std::size_t s1 = request.find(' ');
    std::size_t s2 = request.rfind(' ');
    if (s1 == std::string_view::npos || s2 <= s1) {
        return false;
    }
    rec.url = request.substr(s1 + 1, s2 - s1 - 1);

    const char *p = line.data() + q2 + 1;
    const char *end = line.data() + line.size();
    while (p < end && *p == ' ') {
        ++p;
    }
    auto r1 = std::from_chars(p, end, rec.status);
    if (r1.ec != std::errc()) {
        return false;
    }
    p = r1.ptr;
    while (p < end && *p == ' ') {
        ++p;
    }
    auto r2 = std::from_chars(p, end, rec.ms);
    return r2.ec == std::errc();
}

// Ресурсомістка операція: контрольний хеш рядка (HASH_ROUNDS ітерацій перемішування)
static std::uint64_t heavy_hash(std::string_view line) {
    std::uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : line) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    for (int i = 0; i < HASH_ROUNDS; ++i) {
        h ^= h >> 29;
        h *= 0xBF58476D1CE4E5B9ULL;
        h ^= h >> 32;
    }
    return h;
}

// ---------- Фаза Map: обробка однієї порції рядків ----------
static Stats process_batch(const std::vector<std::string> &lines) {
    Stats s;
    for (const std::string &line : lines) {
        LogRecord rec;
        if (!parse_line(line, rec)) {
            continue;
        }
        ++s.total;
        if (rec.status >= 500 && rec.status <= 599) {
            ++s.errors5xx;
        }
        s.total_ms += static_cast<std::uint64_t>(rec.ms);
        ++s.ip_freq[std::string(rec.ip)];
        ++s.url_freq[std::string(rec.url)];
        s.checksum += heavy_hash(line);
    }
    return s;
}

static bool read_batch(std::ifstream &in, std::vector<std::string> &batch, std::size_t size) {
    batch.clear();
    std::string line;
    while (batch.size() < size && std::getline(in, line)) {
        batch.push_back(std::move(line));
    }
    return !batch.empty();
}

// ---------- Однопотоковий еталон ----------
static Stats run_single(const std::string &path) {
    std::ifstream in(path);
    Stats total;
    std::vector<std::string> batch;
    while (read_batch(in, batch, BATCH_SIZE)) {
        total.merge(process_batch(batch));
    }
    return total;
}

// ---------- MapReduce на пулі потоків ----------
static Stats run_parallel(const std::string &path, std::size_t threads) {
    ThreadPool pool(threads);
    std::ifstream in(path);
    std::vector<std::future<Stats>> futures;
    std::vector<std::string> batch;

    while (read_batch(in, batch, BATCH_SIZE)) {
        auto data = std::make_shared<std::vector<std::string>>(std::move(batch));
        batch.clear();
        futures.push_back(pool.submit([data] { return process_batch(*data); }));
    }

    Stats total;
    for (auto &f : futures) {
        total.merge(f.get());
    }
    pool.shutdown();
    return total;
}

static std::vector<std::pair<std::string, std::uint64_t>> top_n(
    const std::unordered_map<std::string, std::uint64_t> &freq, std::size_t n) {
    std::vector<std::pair<std::string, std::uint64_t>> items(freq.begin(), freq.end());
    std::sort(items.begin(), items.end(), [](const auto &a, const auto &b) {
        return a.second != b.second ? a.second > b.second : a.first < b.first;
    });
    if (items.size() > n) {
        items.resize(n);
    }
    return items;
}

template <typename F>
static double measure_ms(F &&func) {
    auto start = std::chrono::steady_clock::now();
    func();
    auto stop = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::milli>(stop - start).count();
}

int main() {
    std::cout << "Генерація " << RECORDS << " записів логів...\n";
    generate_log_file(LOG_FILE, RECORDS);

    std::cout << "Запуск однопотокового аналізу (Baseline)...\n";
    Stats baseline;
    double t1 = measure_ms([&] { baseline = run_single(LOG_FILE); });

    const std::size_t configs[] = {2, 4, 12};
    struct Result {
        std::size_t threads;
        double time_ms;
        bool identical;
    };
    std::vector<Result> results;

    for (std::size_t n : configs) {
        std::cout << "Запуск MapReduce на " << n << " потоках...\n";
        Stats parallel;
        double tn = measure_ms([&] { parallel = run_parallel(LOG_FILE, n); });
        results.push_back({n, tn, parallel == baseline});
    }

    std::cout << "\n=== Зведена аналітика серверних логів ===\n";
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "Усього оброблено запитів: " << baseline.total << "\n";
    std::cout << "Помилки сервера (5xx):    " << baseline.errors5xx << " ("
              << (baseline.errors5xx * 100.0 / baseline.total) << "%)\n";
    std::cout << "Середній час відповіді:   "
              << (static_cast<double>(baseline.total_ms) / baseline.total) << " мс\n";
    std::cout << "Контрольна сума безпеки:  " << baseline.checksum << "\n";
    std::cout << "Топ-3 найактивніші IP-адреси:\n";
    int place = 1;
    for (const auto &[ip, count] : top_n(baseline.ip_freq, 3)) {
        std::cout << "  " << place++ << ". " << std::left << std::setw(16) << ip << "- "
                  << count << " запитів\n";
    }

    std::cout << "\n=== Порівняльний бенчмарк (Single-Thread vs MapReduce ThreadPool) ===\n";
    std::cout << std::left << std::setw(22) << "Конфігурація" << std::setw(12) << "Час (мс)"
              << std::setw(20) << "Прискорення (S)" << "Валідація\n";
    std::cout << std::string(70, '-') << "\n";
    std::cout << std::left << std::setw(22) << "1 потік (Single)" << std::setw(12) << t1
              << std::setw(20) << "1.00x" << "OK (Еталон)\n";
    for (const Result &r : results) {
        std::string name = "Pool (" + std::to_string(r.threads) + " пот.)";
        std::ostringstream speedup;
        speedup << std::fixed << std::setprecision(2) << (t1 / r.time_ms) << "x";
        std::cout << std::left << std::setw(22) << name << std::setw(12) << r.time_ms
                  << std::setw(20) << speedup.str() << (r.identical ? "OK" : "ПОМИЛКА") << "\n";
    }
    return 0;
}
