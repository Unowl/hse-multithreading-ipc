#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace ipc {

enum class MessageType : std::uint32_t {
    padding = 0,
    text = 1,
    number = 2,
};

struct MessageView {
    MessageType type;
    std::span<const std::byte> payload;
};

class ProducerNode {
public:
    ProducerNode(std::string path, std::size_t queue_size);
    ProducerNode(const ProducerNode&) = delete;
    ProducerNode& operator=(const ProducerNode&) = delete;
    ProducerNode(ProducerNode&& other) noexcept;
    ProducerNode& operator=(ProducerNode&& other) noexcept;
    ~ProducerNode();

    bool Send(MessageType type, std::span<const std::byte> payload);
    bool SendText(std::string_view text);
    bool SendNumber(std::int64_t value);

    void Unlink() const;

private:
    void Close();

    std::string path_;
    int fd_ = -1;
    void* mapping_ = nullptr;
    std::size_t mapping_size_ = 0;
};

class ConsumerNode {
public:
    explicit ConsumerNode(std::string path);
    ConsumerNode(const ConsumerNode&) = delete;
    ConsumerNode& operator=(const ConsumerNode&) = delete;
    ConsumerNode(ConsumerNode&& other) noexcept;
    ConsumerNode& operator=(ConsumerNode&& other) noexcept;
    ~ConsumerNode();

    std::optional<std::vector<std::byte>> TryReceive(MessageType expected_type);

private:
    void Close();

    std::string path_;
    int fd_ = -1;
    void* mapping_ = nullptr;
    std::size_t mapping_size_ = 0;
};

}  // namespace ipc
