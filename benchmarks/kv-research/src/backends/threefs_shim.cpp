// C interface over 3FS's KVCache library (`KvCacheLib.h`) for the comparison
// client. The library's calls are synchronous and may run from any thread.
//
// Values travel through memory registered with the NIC. A call leases a region
// of `batch` slots of `max_value` bytes, registered once and reused.

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "KvCacheLib.h"

using namespace hf3fs::kvcache::lib;

namespace {

// `StorageClientCode::kChunkNotFound`: the library's answer for an absent key.
constexpr int32_t kAbsent = 7007;

struct Region {
  uint8_t *data = nullptr;
  std::shared_ptr<IoBufHandle> handle;
  std::vector<std::shared_ptr<IoBufHandle>> slots;
  ~Region() {
    slots.clear();
    handle.reset();
    std::free(data);
  }
};

void report(char *error, size_t capacity, const std::string &message) {
  if (capacity != 0) std::snprintf(error, capacity, "%s", message.c_str());
}

std::string describe(int32_t code, const std::string &message) {
  return describeErrorCode(code) + " (" + std::to_string(code) + "): " + message;
}

}  // namespace

struct th_3fs {
  std::shared_ptr<KvCacheLibClient> client;
  std::shared_ptr<KvCacheLibTable> table;
  size_t max_value = 0;
  size_t batch = 0;
  std::mutex mutex;
  std::vector<std::unique_ptr<Region>> idle;

  std::unique_ptr<Region> lease() {
    {
      std::lock_guard<std::mutex> guard(mutex);
      if (!idle.empty()) {
        auto region = std::move(idle.back());
        idle.pop_back();
        return region;
      }
    }
    auto region = std::make_unique<Region>();
    const size_t size = max_value * batch;
    if (posix_memalign(reinterpret_cast<void **>(&region->data), 4096, size) != 0) return nullptr;
    region->handle = client->register_io_buf(region->data, size, -1);
    if (!region->handle) return nullptr;
    region->slots.reserve(batch);
    for (size_t index = 0; index < batch; ++index) {
      region->slots.push_back(client->sub_slice(*region->handle, index * max_value, max_value));
    }
    return region;
  }

  void release(std::unique_ptr<Region> region) {
    std::lock_guard<std::mutex> guard(mutex);
    idle.push_back(std::move(region));
  }

  static BlobKey key(const uint8_t *data, size_t length) {
    // The root picks the chain; each key is its own root.
    return BlobKey{.key = SmallBytesKey(data, length), .root = SmallBytesKey(data, length), .depth = 0};
  }
};

extern "C" {

struct th_3fs_slice {
  const uint8_t *data;
  size_t length;
};

th_3fs *th_3fs_open(const char *launcher, const char *table, size_t max_value, size_t batch, char *error,
                    size_t capacity) {
  try {
    static std::once_flag once;
    std::call_once(once, [] { init(); });
    auto client = KvCacheLibClient::createFromMgmtd(launcher, RuntimeConfigType::KVCACHE, std::nullopt);
    if (client.hasError()) {
      report(error, capacity, describe(client.error().code(), client.error().describe()));
      return nullptr;
    }
    auto opened = (*client)->open_table(table);
    if (opened.hasError()) {
      report(error, capacity, describe(opened.error().code(), opened.error().describe()));
      return nullptr;
    }
    auto handle = std::make_unique<th_3fs>();
    handle->client = *client;
    handle->table = *opened;
    handle->max_value = max_value;
    handle->batch = batch;
    return handle.release();
  } catch (const std::exception &exception) {
    report(error, capacity, exception.what());
    return nullptr;
  }
}

// 0 on success; every entry must have been written.
int th_3fs_write(th_3fs *handle, size_t count, const th_3fs_slice *keys, const th_3fs_slice *values,
                 uint64_t timeout_us, char *error, size_t capacity) {
  try {
    if (count == 0 || count > handle->batch) {
      report(error, capacity, "batch size outside the configured limit");
      return -1;
    }
    auto region = handle->lease();
    if (!region) {
      report(error, capacity, "cannot register an IO buffer");
      return -1;
    }
    std::vector<WriteRequest> requests;
    requests.reserve(count);
    for (size_t index = 0; index < count; ++index) {
      if (values[index].length > handle->max_value) {
        report(error, capacity, "value longer than the configured maximum");
        handle->release(std::move(region));
        return -1;
      }
      std::memcpy(region->data + index * handle->max_value, values[index].data, values[index].length);
      requests.push_back(WriteRequest{.key = th_3fs::key(keys[index].data, keys[index].length),
                                      .buf = region->slots[index],
                                      .dataLength = values[index].length});
    }
    auto results = handle->table->write(requests.data(), requests.size(), timeout_us);
    handle->release(std::move(region));
    if (results.size() != count) {
      report(error, capacity, "write returned a different number of results");
      return -1;
    }
    for (const auto &status : results) {
      if (status.hasError()) {
        report(error, capacity, describe(status.code(), status.describe()));
        return -1;
      }
    }
    return 0;
  } catch (const std::exception &exception) {
    report(error, capacity, exception.what());
    return -1;
  }
}

// 0 on success. `found(context, index, bytes, length)` is called once for every
// key that exists, while the bytes are still valid.
int th_3fs_read(th_3fs *handle, size_t count, const th_3fs_slice *keys, uint64_t timeout_us,
                void (*found)(void *, size_t, const uint8_t *, size_t), void *context, char *error,
                size_t capacity) {
  try {
    if (count == 0 || count > handle->batch) {
      report(error, capacity, "batch size outside the configured limit");
      return -1;
    }
    auto region = handle->lease();
    if (!region) {
      report(error, capacity, "cannot register an IO buffer");
      return -1;
    }
    std::vector<ReadRequest> requests;
    requests.reserve(count);
    for (size_t index = 0; index < count; ++index) {
      requests.push_back(ReadRequest{.key = th_3fs::key(keys[index].data, keys[index].length),
                                     .buf = region->slots[index],
                                     .dataLength = handle->max_value});
    }
    // A read without touch does not write the access time.
    auto results = handle->table->read(requests.data(), requests.size(), ReadOptions::withoutTouch(timeout_us));
    int outcome = 0;
    if (results.size() != count) {
      report(error, capacity, "read returned a different number of results");
      outcome = -1;
    }
    for (size_t index = 0; outcome == 0 && index < count; ++index) {
      const auto &result = results[index];
      if (result.hasValue()) {
        if (result->dataLength > handle->max_value) {
          report(error, capacity, "stored value longer than the configured maximum");
          outcome = -1;
        } else {
          found(context, index, region->data + index * handle->max_value, result->dataLength);
        }
      } else if (result.error().code() != kAbsent) {
        report(error, capacity, describe(result.error().code(), result.error().describe()));
        outcome = -1;
      }
    }
    handle->release(std::move(region));
    return outcome;
  } catch (const std::exception &exception) {
    report(error, capacity, exception.what());
    return -1;
  }
}

// 0 on success; removing an absent key is not a failure.
int th_3fs_remove(th_3fs *handle, th_3fs_slice key, uint64_t timeout_us, char *error, size_t capacity) {
  try {
    const BlobKey blob = th_3fs::key(key.data, key.length);
    auto results = handle->table->remove(&blob, 1, timeout_us);
    if (results.size() != 1) {
      report(error, capacity, "remove returned no result");
      return -1;
    }
    if (results[0].hasError() && results[0].code() != kAbsent) {
      report(error, capacity, describe(results[0].code(), results[0].describe()));
      return -1;
    }
    return 0;
  } catch (const std::exception &exception) {
    report(error, capacity, exception.what());
    return -1;
  }
}

void th_3fs_close(th_3fs *handle) {
  handle->idle.clear();
  handle->table.reset();
  handle->client->shutdown();
  delete handle;
}

}  // extern "C"
