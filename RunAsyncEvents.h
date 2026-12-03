#pragma once

#if __has_include(<Arduino.h>)
#include <Arduino.h>
#else
#include <string>
using String = std::string;
#endif

#include <cstddef>
#include <cstdint>
#include <any>
#include <functional>
#include <new>
#include <type_traits>
#include <utility>

namespace arduino_events {

struct Config {
	// Events and callbacks waiting for update().
	size_t eventQueueCapacity = 32;
	// runAsync() jobs waiting for a free worker; more fail with QueueFull.
	size_t workerQueueCapacity = 16;
	// Timers (after/every) that can be active at the same time.
	size_t maxTimers = 16;
	uint8_t workerThreadCount = 1;
	uint32_t defaultTimeoutMs = 30000;
};

enum class ErrorCode : uint8_t {
	None = 0,
	Timeout,
	Cancelled,
	QueueFull,
	InvalidState,
	Network,
	Internal,
};

// Name of an error code, e.g. "Timeout", for printing.
const char* toString(ErrorCode code);

struct Error {
	ErrorCode code = ErrorCode::None;
	int nativeCode = 0;
	String message;
};

template <typename T>
class Result {
 public:
	// A default-constructed Result is an error with ErrorCode::None, ready to
	// be filled by Future::tryGet().
	Result() = default;

	static Result<T> ok(T value);
	static Result<T> err(Error error);

	bool isOk() const;
	const T& value() const;
	T& value();
	const Error& error() const;

 private:
	bool ok_ = false;
	T value_{};
	Error error_{};
};

template <>
class Result<void> {
 public:
	// A default-constructed Result is an error with ErrorCode::None, ready to
	// be filled by Future::tryGet().
	Result() = default;

	static Result<void> ok();
	static Result<void> err(Error error);

	bool isOk() const;
	const Error& error() const;

 private:
	bool ok_ = false;
	Error error_{};
};

template <typename T>
class Future {
 public:
	using SuccessHandler = std::function<void(const T&)>;
	using ErrorHandler = std::function<void(const Error&)>;
	using FinallyHandler = std::function<void()>;

	Future() = default;
	Future(const Future& other);
	Future(Future&& other) noexcept;
	Future& operator=(const Future& other);
	Future& operator=(Future&& other) noexcept;
	~Future();

	Future<T>& onDone(SuccessHandler handler);
	Future<T>& onError(ErrorHandler handler);
	Future<T>& onFinish(FinallyHandler handler);
	Future<T>& withTimeout(uint32_t timeoutMs);

	bool cancel();
	bool isReady() const;
	bool hasError() const;
	bool isCancelled() const;

	bool tryGet(Result<T>& out) const;

 private:
	friend class Runtime;
	explicit Future(uint32_t token);

	uint32_t token_ = 0;
};

template <>
class Future<void> {
 public:
	using SuccessHandler = std::function<void()>;
	using ErrorHandler = std::function<void(const Error&)>;
	using FinallyHandler = std::function<void()>;

	Future() = default;
	Future(const Future& other);
	Future(Future&& other) noexcept;
	Future& operator=(const Future& other);
	Future& operator=(Future&& other) noexcept;
	~Future();

	Future<void>& onDone(SuccessHandler handler);
	Future<void>& onError(ErrorHandler handler);
	Future<void>& onFinish(FinallyHandler handler);
	Future<void>& withTimeout(uint32_t timeoutMs);

	bool cancel();
	bool isReady() const;
	bool hasError() const;
	bool isCancelled() const;

	bool tryGet(Result<void>& out) const;

 private:
	friend class Runtime;
	explicit Future(uint32_t token);

	uint32_t token_ = 0;
};

struct Subscription {
	uint32_t id = 0;

	explicit operator bool() const { return id != 0; }
};

template <typename EventT>
using EventHandler = std::function<void(const EventT&)>;

template <typename T>
class Deferred {
 public:
	Deferred() = default;
	Deferred(const Deferred& other);
	Deferred(Deferred&& other) noexcept;
	Deferred& operator=(const Deferred& other);
	Deferred& operator=(Deferred&& other) noexcept;
	~Deferred();

	bool resolve(T value);
	bool reject(Error error);
	// True once nobody waits for the result anymore (cancelled or timed out).
	bool isCancelled() const;

 private:
	friend class Runtime;
	explicit Deferred(uint32_t token);

	uint32_t token_ = 0;
};

template <>
class Deferred<void> {
 public:
	Deferred() = default;
	Deferred(const Deferred& other);
	Deferred(Deferred&& other) noexcept;
	Deferred& operator=(const Deferred& other);
	Deferred& operator=(Deferred&& other) noexcept;
	~Deferred();

	bool resolve();
	bool reject(Error error);
	// True once nobody waits for the result anymore (cancelled or timed out).
	bool isCancelled() const;

 private:
	friend class Runtime;
	explicit Deferred(uint32_t token);

	uint32_t token_ = 0;
};

class Runtime {
 public:
	static Runtime& instance();

	bool begin(const Config& config = {});
	void end();
	bool isRunning() const;

	// Call from sketch loop() to dispatch queued callbacks on sketch context.
	void update(uint32_t budgetMs = 0);

	// Events, timer ticks and future callbacks lost since begin() because the
	// queue was full or out of memory: increase eventQueueCapacity if not 0.
	uint32_t droppedCallbacks() const;

	template <typename EventT>
	Subscription listen(EventHandler<EventT> handler) {
		return registerHandler(typeId<EventT>(),
											 [handler = std::move(handler)](const void* rawEvent) {
												 handler(*static_cast<const EventT*>(rawEvent));
											 },
											 false);
	}

	template <typename EventT>
	Subscription listenOnce(EventHandler<EventT> handler) {
		return registerHandler(typeId<EventT>(),
											 [handler = std::move(handler)](const void* rawEvent) {
												 handler(*static_cast<const EventT*>(rawEvent));
											 },
											 true);
	}

	// Events up to this size that are trivially copyable (no String, no
	// pointers to owned memory) are stored inside the queue itself.
	static constexpr size_t kInlineEventSize = 32;

	// Queues a copy of the event; listeners run later, from update().
	// Safe from interrupt handlers for trivially copyable events of at most
	// kInlineEventSize bytes. Returns false if the event could not be queued.
	template <typename EventT>
	bool post(const EventT& event) {
		if constexpr (std::is_trivially_copyable<EventT>::value &&
									sizeof(EventT) <= kInlineEventSize &&
									alignof(EventT) <= alignof(std::max_align_t)) {
			return postInline(typeId<EventT>(), &event, sizeof(EventT));
		} else {
			if (inIsr()) {
				return false;
			}
			auto* copy = new (std::nothrow) EventT(event);
			if (copy == nullptr) {
				return false;
			}
			return postOwned(typeId<EventT>(), copy,
											 [](void* raw) { delete static_cast<EventT*>(raw); });
		}
	}

	bool unlisten(Subscription subscription);
	uint32_t after(uint32_t delayMs, std::function<void()> callback);
	uint32_t every(uint32_t periodMs, std::function<void()> callback);
	bool cancelTimer(uint32_t timerId);

	template <typename T>
	Future<T> runAsync(std::function<void(Deferred<T>)> start) {
		return createDeferred<T>(std::move(start));
	}

	Future<void> runAsync(std::function<void(Deferred<void>)> start);

	// Internal hooks used by Future/Deferred templates.
	void futureOnSuccess(uint32_t token, std::function<void(const std::any&)> onSuccess);
	void futureOnError(uint32_t token, std::function<void(const Error&)> onError);
	void futureOnFinally(uint32_t token, std::function<void()> onFinally);
	void futureSetTimeout(uint32_t token, uint32_t timeoutMs);

	bool futureCancel(uint32_t token);
	bool futureIsReady(uint32_t token) const;
	bool futureHasError(uint32_t token) const;
	bool futureIsCancelled(uint32_t token) const;
	bool futureTryGetAny(uint32_t token, std::any& outValue, Error& outError,
									 bool& outHasError) const;
	bool futureResolveAny(uint32_t token, std::any value);
	bool futureReject(uint32_t token, Error error);
	bool futureIsAbandoned(uint32_t token) const;

	// Handle reference counting: a future's state is freed once no Future and
	// no Deferred refer to it anymore.
	void futureRetain(uint32_t token, bool deferred);
	void futureRelease(uint32_t token, bool deferred);

 private:
	using RawEventHandler = std::function<void(const void*)>;

	Runtime();

	template <typename EventT>
	static size_t typeId() {
		static const uint8_t kTypeTag = 0;
		return reinterpret_cast<size_t>(&kTypeTag);
	}

	Subscription registerHandler(size_t eventTypeId, RawEventHandler handler, bool once);
	static bool inIsr();
	bool postInline(size_t eventTypeId, const void* eventData, size_t eventSize);
	bool postOwned(size_t eventTypeId, void* eventData, void (*destroy)(void*));
	uint32_t allocFutureToken();
	bool enqueue(std::function<void()> callback);
	bool enqueueWorker(std::function<void()> callback);

	template <typename T>
	Future<T> createDeferred(std::function<void(Deferred<T>)> start);
};

// Global Events object — use like Serial, Wire, WiFi.
extern Runtime& Events;

inline bool begin(const Config& config = {}) { return Events.begin(config); }
inline void update(uint32_t budgetMs = 0) { Events.update(budgetMs); }

template <typename T>
Result<T> Result<T>::ok(T value) {
	Result<T> out;
	out.ok_ = true;
	out.value_ = std::move(value);
	return out;
}

template <typename T>
Result<T> Result<T>::err(Error error) {
	Result<T> out;
	out.ok_ = false;
	out.error_ = std::move(error);
	return out;
}

template <typename T>
bool Result<T>::isOk() const {
	return ok_;
}

template <typename T>
const T& Result<T>::value() const {
	return value_;
}

template <typename T>
T& Result<T>::value() {
	return value_;
}

template <typename T>
const Error& Result<T>::error() const {
	return error_;
}

template <typename T>
Future<T>::Future(uint32_t token) : token_(token) {
	Runtime::instance().futureRetain(token_, false);
}

template <typename T>
Future<T>::Future(const Future& other) : token_(other.token_) {
	Runtime::instance().futureRetain(token_, false);
}

template <typename T>
Future<T>::Future(Future&& other) noexcept : token_(other.token_) {
	other.token_ = 0;
}

template <typename T>
Future<T>& Future<T>::operator=(const Future& other) {
	if (this != &other) {
		Runtime::instance().futureRetain(other.token_, false);
		Runtime::instance().futureRelease(token_, false);
		token_ = other.token_;
	}
	return *this;
}

template <typename T>
Future<T>& Future<T>::operator=(Future&& other) noexcept {
	if (this != &other) {
		Runtime::instance().futureRelease(token_, false);
		token_ = other.token_;
		other.token_ = 0;
	}
	return *this;
}

template <typename T>
Future<T>::~Future() {
	Runtime::instance().futureRelease(token_, false);
}

template <typename T>
Future<T>& Future<T>::onDone(SuccessHandler handler) {
	Runtime::instance().futureOnSuccess(
		token_, [handler = std::move(handler)](const std::any& value) {
			handler(std::any_cast<const T&>(value));
		});
	return *this;
}

template <typename T>
Future<T>& Future<T>::onError(ErrorHandler handler) {
	Runtime::instance().futureOnError(token_, std::move(handler));
	return *this;
}

template <typename T>
Future<T>& Future<T>::onFinish(FinallyHandler handler) {
	Runtime::instance().futureOnFinally(token_, std::move(handler));
	return *this;
}

template <typename T>
Future<T>& Future<T>::withTimeout(uint32_t timeoutMs) {
	Runtime::instance().futureSetTimeout(token_, timeoutMs);
	return *this;
}

template <typename T>
bool Future<T>::cancel() {
	return Runtime::instance().futureCancel(token_);
}

template <typename T>
bool Future<T>::isReady() const {
	return Runtime::instance().futureIsReady(token_);
}

template <typename T>
bool Future<T>::hasError() const {
	return Runtime::instance().futureHasError(token_);
}

template <typename T>
bool Future<T>::isCancelled() const {
	return Runtime::instance().futureIsCancelled(token_);
}

template <typename T>
bool Future<T>::tryGet(Result<T>& out) const {
	std::any value;
	Error error;
	bool hasError = false;
	if (!Runtime::instance().futureTryGetAny(token_, value, error, hasError)) {
		return false;
	}

	if (hasError) {
		out = Result<T>::err(std::move(error));
		return true;
	}

	out = Result<T>::ok(std::any_cast<T>(std::move(value)));
	return true;
}

template <typename T>
Deferred<T>::Deferred(uint32_t token) : token_(token) {
	Runtime::instance().futureRetain(token_, true);
}

template <typename T>
Deferred<T>::Deferred(const Deferred& other) : token_(other.token_) {
	Runtime::instance().futureRetain(token_, true);
}

template <typename T>
Deferred<T>::Deferred(Deferred&& other) noexcept : token_(other.token_) {
	other.token_ = 0;
}

template <typename T>
Deferred<T>& Deferred<T>::operator=(const Deferred& other) {
	if (this != &other) {
		Runtime::instance().futureRetain(other.token_, true);
		Runtime::instance().futureRelease(token_, true);
		token_ = other.token_;
	}
	return *this;
}

template <typename T>
Deferred<T>& Deferred<T>::operator=(Deferred&& other) noexcept {
	if (this != &other) {
		Runtime::instance().futureRelease(token_, true);
		token_ = other.token_;
		other.token_ = 0;
	}
	return *this;
}

template <typename T>
Deferred<T>::~Deferred() {
	Runtime::instance().futureRelease(token_, true);
}

template <typename T>
bool Deferred<T>::resolve(T value) {
	return Runtime::instance().futureResolveAny(token_, std::any(std::move(value)));
}

template <typename T>
bool Deferred<T>::reject(Error error) {
	return Runtime::instance().futureReject(token_, std::move(error));
}

template <typename T>
bool Deferred<T>::isCancelled() const {
	return Runtime::instance().futureIsAbandoned(token_);
}

template <typename T>
Future<T> Runtime::createDeferred(std::function<void(Deferred<T>)> start) {
	const uint32_t token = allocFutureToken();
	if (token == 0) {
		return Future<T>();
	}

	// The Future and a Deferred are created before enqueueing, so the state stays
	// alive even if the job cannot be queued and is destroyed immediately.
	Future<T> future(token);
	Deferred<T> deferred(token);
	if (!enqueueWorker([start = std::move(start), deferred]() mutable {
		start(std::move(deferred));
	})) {
		Error err;
		err.code = ErrorCode::QueueFull;
		err.message = "worker queue full";
		futureReject(token, std::move(err));
	}

	return future;
}

}  // namespace arduino_events

