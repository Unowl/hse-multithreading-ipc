#include "ipc_queue.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

int main(int argc, char** argv) {
    try {
        const std::string path = argc > 1 ? argv[1] : "/hw5_demo_queue";
        const int messages_to_read = argc > 2 ? std::stoi(argv[2]) : 3;

        ipc::ConsumerNode consumer(path);
        std::cout << "consumer: attached to " << path << " and waits for text messages only\n";

        int received = 0;
        while (received < messages_to_read) {
            auto payload = consumer.TryReceive(ipc::MessageType::text);
            if (!payload.has_value()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
                continue;
            }

            std::string text(payload->size(), '\0');
            std::memcpy(text.data(), payload->data(), payload->size());
            ++received;
            std::cout << "consumer: received text '" << text << "'\n";
        }

        std::cout << "consumer: done, all number messages were skipped\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& ex) {
        std::cerr << "consumer error: " << ex.what() << '\n';
        return EXIT_FAILURE;
    }
}
