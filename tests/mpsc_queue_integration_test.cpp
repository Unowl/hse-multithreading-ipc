#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace {

std::string ReadFile(const std::filesystem::path& path) {
    std::ifstream input(path);
    if (!input) {
        throw std::runtime_error("failed to open log file " + path.string());
    }

    return std::string(
        std::istreambuf_iterator<char>(input),
        std::istreambuf_iterator<char>());
}

int SpawnAndWait(const std::filesystem::path& executable,
                 const std::vector<std::string>& arguments,
                 const std::filesystem::path& log_path) {
    pid_t pid = fork();
    if (pid == -1) {
        throw std::runtime_error("fork failed");
    }

    if (pid == 0) {
        FILE* log = freopen(log_path.c_str(), "w", stdout);
        if (log == nullptr) {
            _exit(127);
        }

        if (freopen(log_path.c_str(), "a", stderr) == nullptr) {
            _exit(127);
        }

        std::vector<char*> argv;
        argv.reserve(arguments.size() + 2);
        argv.push_back(const_cast<char*>(executable.c_str()));
        for (const auto& argument : arguments) {
            argv.push_back(const_cast<char*>(argument.c_str()));
        }
        argv.push_back(nullptr);

        execv(executable.c_str(), argv.data());
        _exit(127);
    }

    int status = 0;
    if (waitpid(pid, &status, 0) == -1) {
        throw std::runtime_error("waitpid failed");
    }

    return status;
}

void RequireSuccess(int status, std::string_view process_name, const std::string& output) {
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        throw std::runtime_error(std::string(process_name) + " failed with output:\n" + output);
    }
}

void RequireContains(const std::string& haystack, std::string_view needle, std::string_view message) {
    if (haystack.find(needle) == std::string::npos) {
        throw std::runtime_error(std::string(message) + "\nMissing fragment: " + std::string(needle) + "\nFull output:\n" + haystack);
    }
}

int CountOccurrences(const std::string& haystack, std::string_view needle) {
    int count = 0;
    std::size_t pos = 0;
    while ((pos = haystack.find(needle, pos)) != std::string::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::filesystem::path build_dir = argc > 1 ? std::filesystem::path(argv[1]) : std::filesystem::current_path();
        const auto producer = build_dir / "producer_demo";
        const auto consumer = build_dir / "consumer_demo";

        const std::string queue_path = "/hw5_ctest_queue_" + std::to_string(static_cast<long long>(::getpid()));
        const auto producer1_log = build_dir / "producer1_test.log";
        const auto producer2_log = build_dir / "producer2_test.log";
        const auto consumer_log = build_dir / "consumer_test.log";

        const int producer1_status = SpawnAndWait(producer, {queue_path, "4096", "--reset"}, producer1_log);
        const int producer2_status = SpawnAndWait(producer, {queue_path, "4096"}, producer2_log);
        const int consumer_status = SpawnAndWait(consumer, {queue_path, "6"}, consumer_log);

        const std::string producer1_output = ReadFile(producer1_log);
        const std::string producer2_output = ReadFile(producer2_log);
        const std::string consumer_output = ReadFile(consumer_log);

        RequireSuccess(producer1_status, "producer1", producer1_output);
        RequireSuccess(producer2_status, "producer2", producer2_output);
        RequireSuccess(consumer_status, "consumer", consumer_output);

        RequireContains(producer1_output, "producer: sent text 'text message #1'", "producer1 did not send expected text message");
        RequireContains(producer2_output, "producer: sent text 'text message #3'", "producer2 did not send expected text message");
        RequireContains(consumer_output, "consumer: done, all number messages were skipped", "consumer did not finish expected filtering scenario");

        if (CountOccurrences(consumer_output, "consumer: received text '") != 6) {
            throw std::runtime_error("consumer should receive exactly 6 text messages\nFull output:\n" + consumer_output);
        }

        std::filesystem::remove(producer1_log);
        std::filesystem::remove(producer2_log);
        std::filesystem::remove(consumer_log);

        std::cout << "mpsc_queue_integration_test passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& ex) {
        std::cerr << "mpsc_queue_integration_test failed: " << ex.what() << '\n';
        return EXIT_FAILURE;
    }
}
