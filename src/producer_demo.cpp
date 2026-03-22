#include "ipc_queue.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <thread>

int main(int argc, char** argv) {
    try {
        const std::string path = argc > 1 ? argv[1] : "/hw5_demo_queue";
        const std::size_t queue_size = argc > 2 ? static_cast<std::size_t>(std::stoull(argv[2])) : 4096;
        const bool reset_queue = argc > 3 && std::string_view(argv[3]) == "--reset";

        if (reset_queue) {
            shm_unlink(path.c_str());
        }
        ipc::ProducerNode producer(path, queue_size);

        std::cout << "producer: created queue " << path << " with size " << queue_size << '\n';

        for (int i = 0; i < 3; ++i) {
            const std::string text = "text message #" + std::to_string(i + 1);
            while (!producer.SendText(text)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            std::cout << "producer: sent text '" << text << "'\n";

            const std::int64_t value = 100 + i;
            while (!producer.SendNumber(value)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            std::cout << "producer: sent number " << value << '\n';
        }

        std::cout << "producer: finished sending, queue is left available for consumer\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& ex) {
        std::cerr << "producer error: " << ex.what() << '\n';
        return EXIT_FAILURE;
    }
}
