#include <atomic>
#include <iostream>
#include <latch>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "ThreadPool.hpp"

static void test_exceptions() {
    std::cout << "=== Тест 1: Перевірка винятків та std::future ===\n";
    ThreadPool pool(4);

    auto f1 = pool.submit([] { return 42; });
    auto f2 = pool.submit([](const std::string &s) { return s; },
                          std::string("Успішне обчислення"));
    auto f3 = pool.submit([]() -> int {
        throw std::runtime_error("Помилка обчислення всередині робочого потоку!");
    });

    std::cout << "Результат f1: " << f1.get() << "\n";
    std::cout << "Результат f2: " << f2.get() << "\n";

    std::cout << "Очікуємо результат аварійної задачі...\n";
    try {
        f3.get();
        std::cout << "[ПОМИЛКА] Виняток не було перехоплено\n";
    } catch (const std::exception &e) {
        std::cout << "[OK] Виняток успішно перехоплено у main: " << e.what() << "\n";
    }

    pool.shutdown();
    try {
        pool.submit([] { return 0; });
        std::cout << "[ПОМИЛКА] Задачу прийнято після зупинки пулу\n";
    } catch (const std::runtime_error &e) {
        std::cout << "[OK] Заблоковано submit після зупинки: " << e.what() << "\n";
    }
}

static void test_stress() {
    constexpr int GENERATORS = 4;
    constexpr int TASKS_PER_GENERATOR = 2500;
    constexpr int EXPECTED = GENERATORS * TASKS_PER_GENERATOR;

    std::cout << "\n=== Тест 2: Багатопотоковий стрес-тест (" << EXPECTED << " задач) ===\n";

    std::atomic<int> counter{0};
    {
        ThreadPool pool;
        std::latch start(GENERATORS);
        std::vector<std::thread> generators;

        for (int g = 0; g < GENERATORS; ++g) {
            generators.emplace_back([&pool, &counter, &start] {
                start.arrive_and_wait(); // усі генератори стартують одночасно
                for (int i = 0; i < TASKS_PER_GENERATOR; ++i) {
                    pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); });
                }
            });
        }
        for (auto &t : generators) {
            t.join();
        }
        pool.shutdown(); // плавна зупинка: задачі з черги довиконуються
    }

    std::cout << "Очікувано виконаних задач: " << EXPECTED << "\n";
    std::cout << "Фактично виконано задач:   " << counter.load() << "\n";
    if (counter.load() == EXPECTED) {
        std::cout << "[OK] Стрес-тест пройдено без втрат і взаємних блокувань!\n";
    } else {
        std::cout << "[ПОМИЛКА] Кількість виконаних задач не збігається\n";
    }
}

int main() {
    test_exceptions();
    test_stress();
    return 0;
}