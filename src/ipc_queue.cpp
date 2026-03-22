#include "ipc_queue.hpp"

#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

namespace ipc {
namespace {

constexpr std::uint64_t kMagic = 0x4d50534351554555ULL;
constexpr std::uint32_t kVersion = 1;
constexpr std::size_t kAlignment = alignof(std::max_align_t);
constexpr std::uint32_t kRecordReady = 1;

std::size_t AlignUp(std::size_t value, std::size_t alignment) {
    return (value + alignment - 1) / alignment * alignment;
}

struct alignas(64) SharedHeader {
    std::uint64_t magic;
    std::uint32_t version;
    std::uint32_t reserved0;
    std::uint64_t total_mapping_size;
    std::uint64_t buffer_size;
    alignas(64) std::atomic<std::uint64_t> write_head;
    alignas(64) std::atomic<std::uint64_t> read_tail;
};

struct RecordHeader {
    std::atomic<std::uint32_t> state;
    std::uint32_t type;
    std::uint32_t payload_size;
    std::uint32_t record_size;
};

static_assert(std::atomic<std::uint32_t>::is_always_lock_free);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

SharedHeader* GetHeader(void* mapping) {
    return static_cast<SharedHeader*>(mapping);
}

const SharedHeader* GetHeader(const void* mapping) {
    return static_cast<const SharedHeader*>(mapping);
}

std::byte* GetBuffer(void* mapping) {
    return static_cast<std::byte*>(mapping) + AlignUp(sizeof(SharedHeader), kAlignment);
}

const std::byte* GetBuffer(const void* mapping) {
    return static_cast<const std::byte*>(mapping) + AlignUp(sizeof(SharedHeader), kAlignment);
}

void ThrowErrno(std::string_view message) {
    throw std::runtime_error(std::string(message) + ": " + std::strerror(errno));
}

void ValidateHeader(const SharedHeader& header) {
    if (header.magic != kMagic) {
        throw std::runtime_error("shared memory contains unknown queue format");
    }
    if (header.version != kVersion) {
        throw std::runtime_error("shared memory protocol version mismatch");
    }
}

}  // namespace

ProducerNode::ProducerNode(std::string path, const std::size_t queue_size) : path_(std::move(path)) {
    if (queue_size < 256) {
        throw std::runtime_error("queue_size must be at least 256 bytes");
    }

    const std::size_t buffer_offset = AlignUp(sizeof(SharedHeader), kAlignment);
    const std::size_t normalized_queue_size = AlignUp(queue_size, kAlignment);
    const std::size_t requested_mapping_size = buffer_offset + normalized_queue_size;

    fd_ = shm_open(path_.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
    if (fd_ != -1) {
        mapping_size_ = requested_mapping_size;

        if (ftruncate(fd_, static_cast<off_t>(mapping_size_)) == -1) {
            const int saved_errno = errno;
            Close();
            shm_unlink(path_.c_str());
            errno = saved_errno;
            ThrowErrno("ftruncate failed");
        }

        mapping_ = mmap(nullptr, mapping_size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (mapping_ == MAP_FAILED) {
            mapping_ = nullptr;
            const int saved_errno = errno;
            Close();
            shm_unlink(path_.c_str());
            errno = saved_errno;
            ThrowErrno("mmap failed");
        }

        std::memset(mapping_, 0, mapping_size_);

        auto* header = GetHeader(mapping_);
        header->total_mapping_size = mapping_size_;
        header->buffer_size = normalized_queue_size;
        header->write_head.store(0, std::memory_order_relaxed);
        header->read_tail.store(0, std::memory_order_relaxed);
        header->version = kVersion;
        header->magic = kMagic;
        return;
    }

    if (errno != EEXIST) {
        ThrowErrno("shm_open create failed");
    }

    fd_ = shm_open(path_.c_str(), O_RDWR, 0666);
    if (fd_ == -1) {
        ThrowErrno("shm_open open failed");
    }

    struct stat st {};
    for (int attempt = 0; attempt < 100; ++attempt) {
        if (fstat(fd_, &st) == -1) {
            const int saved_errno = errno;
            Close();
            errno = saved_errno;
            ThrowErrno("fstat failed");
        }

        if (st.st_size > 0) {
            break;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    mapping_size_ = static_cast<std::size_t>(st.st_size);
    if (mapping_size_ == 0) {
        Close();
        throw std::runtime_error("shared memory queue is not initialized yet");
    }

    mapping_ = mmap(nullptr, mapping_size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mapping_ == MAP_FAILED) {
        mapping_ = nullptr;
        const int saved_errno = errno;
        Close();
        errno = saved_errno;
        ThrowErrno("mmap failed");
    }

    const auto* header = GetHeader(mapping_);
    for (int attempt = 0; attempt < 100; ++attempt) {
        if (header->magic == kMagic && header->version == kVersion) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    ValidateHeader(*header);
    if (header->total_mapping_size != mapping_size_) {
        throw std::runtime_error("shared memory size mismatch");
    }
    if (header->buffer_size != normalized_queue_size) {
        throw std::runtime_error("shared memory queue size mismatch");
    }
}

ProducerNode::ProducerNode(ProducerNode&& other) noexcept
    : path_(std::move(other.path_)), fd_(other.fd_), mapping_(other.mapping_), mapping_size_(other.mapping_size_) {
    other.fd_ = -1;
    other.mapping_ = nullptr;
    other.mapping_size_ = 0;
}

ProducerNode& ProducerNode::operator=(ProducerNode&& other) noexcept {
    if (this != &other) {
        Close();
        path_ = std::move(other.path_);
        fd_ = other.fd_;
        mapping_ = other.mapping_;
        mapping_size_ = other.mapping_size_;
        other.fd_ = -1;
        other.mapping_ = nullptr;
        other.mapping_size_ = 0;
    }
    return *this;
}

ProducerNode::~ProducerNode() {
    Close();
}

bool ProducerNode::Send(const MessageType type, const std::span<const std::byte> payload) {
    auto* header = GetHeader(mapping_);
    auto* buffer = GetBuffer(mapping_);
    const std::size_t buffer_size = header->buffer_size;
    const std::size_t record_size = AlignUp(sizeof(RecordHeader) + payload.size(), kAlignment);

    if (record_size > buffer_size) {
        return false;
    }

    while (true) {
        std::uint64_t head = header->write_head.load(std::memory_order_acquire);
        const std::uint64_t tail = header->read_tail.load(std::memory_order_acquire);
        const std::size_t used = static_cast<std::size_t>(head - tail);
        const std::size_t offset = static_cast<std::size_t>(head % buffer_size);

        std::size_t reserve_size = record_size;
        bool needs_wrap = false;
        if (offset + record_size > buffer_size) {
            reserve_size += buffer_size - offset;
            needs_wrap = true;
        }

        if (reserve_size > buffer_size - used) {
            return false;
        }

        if (!header->write_head.compare_exchange_weak(
                head, head + reserve_size, std::memory_order_acq_rel, std::memory_order_acquire)) {
            continue;
        }

        std::size_t write_offset = offset;
        if (needs_wrap) {
            auto* padding = reinterpret_cast<RecordHeader*>(buffer + offset);
            padding->type = static_cast<std::uint32_t>(MessageType::padding);
            padding->payload_size = 0;
            padding->record_size = static_cast<std::uint32_t>(buffer_size - offset);
            padding->state.store(kRecordReady, std::memory_order_release);
            write_offset = 0;
        }

        auto* record = reinterpret_cast<RecordHeader*>(buffer + write_offset);
        record->type = static_cast<std::uint32_t>(type);
        record->payload_size = static_cast<std::uint32_t>(payload.size());
        record->record_size = static_cast<std::uint32_t>(record_size);
        std::memcpy(reinterpret_cast<std::byte*>(record) + sizeof(RecordHeader), payload.data(), payload.size());
        record->state.store(kRecordReady, std::memory_order_release);
        return true;
    }
}

bool ProducerNode::SendText(const std::string_view text) {
    const auto* begin = reinterpret_cast<const std::byte*>(text.data());
    return Send(MessageType::text, std::span<const std::byte>(begin, text.size()));
}

bool ProducerNode::SendNumber(const std::int64_t value) {
    const auto* begin = reinterpret_cast<const std::byte*>(&value);
    return Send(MessageType::number, std::span<const std::byte>(begin, sizeof(value)));
}

void ProducerNode::Unlink() const {
    if (!path_.empty()) {
        shm_unlink(path_.c_str());
    }
}

void ProducerNode::Close() {
    if (mapping_ != nullptr) {
        munmap(mapping_, mapping_size_);
        mapping_ = nullptr;
    }
    if (fd_ != -1) {
        close(fd_);
        fd_ = -1;
    }
}

ConsumerNode::ConsumerNode(std::string path) : path_(std::move(path)) {
    fd_ = shm_open(path_.c_str(), O_RDWR, 0666);
    if (fd_ == -1) {
        ThrowErrno("shm_open open failed");
    }

    struct stat st {};
    if (fstat(fd_, &st) == -1) {
        const int saved_errno = errno;
        Close();
        errno = saved_errno;
        ThrowErrno("fstat failed");
    }

    mapping_size_ = static_cast<std::size_t>(st.st_size);
    mapping_ = mmap(nullptr, mapping_size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mapping_ == MAP_FAILED) {
        mapping_ = nullptr;
        const int saved_errno = errno;
        Close();
        errno = saved_errno;
        ThrowErrno("mmap failed");
    }

    const auto* header = GetHeader(mapping_);
    ValidateHeader(*header);
    if (header->total_mapping_size != mapping_size_) {
        throw std::runtime_error("shared memory size mismatch");
    }
}

ConsumerNode::ConsumerNode(ConsumerNode&& other) noexcept
    : path_(std::move(other.path_)), fd_(other.fd_), mapping_(other.mapping_), mapping_size_(other.mapping_size_) {
    other.fd_ = -1;
    other.mapping_ = nullptr;
    other.mapping_size_ = 0;
}

ConsumerNode& ConsumerNode::operator=(ConsumerNode&& other) noexcept {
    if (this != &other) {
        Close();
        path_ = std::move(other.path_);
        fd_ = other.fd_;
        mapping_ = other.mapping_;
        mapping_size_ = other.mapping_size_;
        other.fd_ = -1;
        other.mapping_ = nullptr;
        other.mapping_size_ = 0;
    }
    return *this;
}

ConsumerNode::~ConsumerNode() {
    Close();
}

std::optional<std::vector<std::byte>> ConsumerNode::TryReceive(const MessageType expected_type) {
    auto* header = GetHeader(mapping_);
    auto* buffer = GetBuffer(mapping_);
    const std::size_t buffer_size = header->buffer_size;

    while (true) {
        const std::uint64_t tail = header->read_tail.load(std::memory_order_acquire);
        const std::uint64_t head = header->write_head.load(std::memory_order_acquire);
        if (tail == head) {
            return std::nullopt;
        }

        const std::size_t offset = static_cast<std::size_t>(tail % buffer_size);
        auto* record = reinterpret_cast<RecordHeader*>(buffer + offset);
        if (record->state.load(std::memory_order_acquire) != kRecordReady) {
            return std::nullopt;
        }

        const std::size_t record_size = record->record_size;
        const auto type = static_cast<MessageType>(record->type);

        if (type == MessageType::padding) {
            header->read_tail.store(tail + record_size, std::memory_order_release);
            record->state.store(0, std::memory_order_release);
            continue;
        }

        if (type != expected_type) {
            header->read_tail.store(tail + record_size, std::memory_order_release);
            record->state.store(0, std::memory_order_release);
            continue;
        }

        const auto* payload_begin = reinterpret_cast<const std::byte*>(record) + sizeof(RecordHeader);
        std::vector<std::byte> payload(payload_begin, payload_begin + record->payload_size);
        header->read_tail.store(tail + record_size, std::memory_order_release);
        record->state.store(0, std::memory_order_release);
        return payload;
    }
}

void ConsumerNode::Close() {
    if (mapping_ != nullptr) {
        munmap(mapping_, mapping_size_);
        mapping_ = nullptr;
    }
    if (fd_ != -1) {
        close(fd_);
        fd_ = -1;
    }
}

}  // namespace ipc
