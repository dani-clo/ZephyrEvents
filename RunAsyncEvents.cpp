#include "RunAsyncEvents.h"

#include <algorithm>
#include <any>
#include <atomic>
#include <cstring>
#include <memory>
#include <new>
#include <unordered_map>
#include <vector>

#if __has_include(<zephyr/kernel.h>)
#include <zephyr/kernel.h>
#include <zephyr/sys/printk.h>
#else
#error "This library requires Zephyr environment."
#endif

namespace arduino_events {

Runtime& Events = Runtime::instance();

// Worker stacks are reserved statically for all kMaxWorkerThreads workers,
// whatever Config::workerThreadCount is: override these to save RAM or to
// give jobs more stack.
#ifndef RUNASYNCEVENTS_MAX_WORKER_THREADS
#define RUNASYNCEVENTS_MAX_WORKER_THREADS 4
#endif
#ifndef RUNASYNCEVENTS_WORKER_STACK_SIZE
#define RUNASYNCEVENTS_WORKER_STACK_SIZE 3072
#endif

namespace {
constexpr size_t kMaxWorkerThreads = RUNASYNCEVENTS_MAX_WORKER_THREADS;
constexpr size_t kWorkerStackSize = RUNASYNCEVENTS_WORKER_STACK_SIZE;
K_THREAD_STACK_ARRAY_DEFINE(g_workerStacks, kMaxWorkerThreads, kWorkerStackSize);
struct k_work_q g_workerQueues[kMaxWorkerThreads];
bool g_workerQueueStarted[kMaxWorkerThreads] = {};
}  // namespace

namespace {

template <typename MutexT>
class LockGuard {
 public:
	 explicit LockGuard(MutexT& mutex) : mutex_(mutex) {
		mutex_.lock();
	 }

	 ~LockGuard() {
		mutex_.unlock();
	 }

	 LockGuard(const LockGuard&) = delete;
	 LockGuard& operator=(const LockGuard&) = delete;

 private:
	 MutexT& mutex_;
};

struct RuntimeMutex {
	 RuntimeMutex() {
		k_mutex_init(&mutex_);
	 }

	 void lock() {
		(void)k_mutex_lock(&mutex_, K_FOREVER);
	 }

	 bool try_lock() {
		return k_mutex_lock(&mutex_, K_NO_WAIT) == 0;
	 }

	 void unlock() {
		(void)k_mutex_unlock(&mutex_);
	 }

 private:
	 struct k_mutex mutex_;
};

	// One slot of the main-context queue: either a callback (eventTypeId == 0)
	// or a posted event, stored in inlineEvent or, if context is set, on heap.
	struct QueuedCallback {
		void (*invoke)(void*) = nullptr;
		void (*destroy)(void*) = nullptr;
		void* context = nullptr;
		size_t eventTypeId = 0;
		alignas(std::max_align_t) uint8_t inlineEvent[Runtime::kInlineEventSize];
	};

	struct CallbackPayload {
		std::function<void()> callback;
	};

	struct WorkerJob {
		struct k_work work;
		std::function<void()> callback;
		std::atomic<bool> completed{true};
	};

	void invokeCallbackPayload(void* context) {
		auto* payload = static_cast<CallbackPayload*>(context);
		payload->callback();
	}

	void destroyCallbackPayload(void* context) {
		auto* payload = static_cast<CallbackPayload*>(context);
		payload->~CallbackPayload();
		k_free(payload);
	}

	void workerJobHandler(struct k_work* work) {
		auto* job = CONTAINER_OF(work, WorkerJob, work);
		{
			auto callback = std::move(job->callback);
			job->callback = nullptr;
			if (callback) {
				callback();
			}
		}
		job->completed.store(true, std::memory_order_release);
	}

	struct TimerEntry {
		uint32_t id = 0;
		uint32_t periodMs = 0;
		bool repeat = false;
		bool cancelled = true;
		bool active = false;
		bool pending = false;
		uint32_t generation = 0;
		std::function<void()> callback;
		struct k_work_delayable work;
	};

	struct RuntimeState;

	bool pushCallbackLocked(RuntimeState& state, std::function<void()> callback);
	void drainCallbackQueueLocked(RuntimeState& state);
	void timerWorkHandler(struct k_work* work);

uint64_t nowMs() {
	// k_uptime_get() is 64-bit and monotonic; the 32-bit HW cycle counter
	// wraps within seconds on fast cores (e.g. ~9 s at 480 MHz).
	return static_cast<uint64_t>(k_uptime_get());
}

struct HandlerEntry {
	uint32_t id = 0;
	size_t eventTypeId = 0;
	std::function<void(const void*)> handler;
	bool once = false;
};

struct FutureState {
	bool ready = false;
	bool cancelled = false;
	bool hasError = false;
	// Set when the result is no longer wanted (cancel or timeout).
	bool abandoned = false;
	uint32_t futureRefs = 0;
	uint32_t deferredRefs = 0;
	uint64_t timeoutAtMs = 0;
	Error error;
	std::any value;

	std::vector<std::function<void(const std::any&)>> onSuccess;
	std::vector<std::function<void(const Error&)>> onError;
	std::vector<std::function<void()>> onFinally;
};

struct RuntimeState {
	Config config;
	// volatile: also read from interrupt context by post(), without the mutex.
	volatile bool running = false;
	uint32_t nextSubscriptionId = 1;
	uint32_t nextTimerId = 1;
	uint32_t nextFutureToken = 1;
	uint32_t timerGeneration = 0;
	size_t workerQueueCount = 1;
	uint32_t nextWorkerQueue = 0;
	size_t pendingWorkerJobs = 0;

	std::vector<HandlerEntry> handlers;
	std::vector<std::unique_ptr<TimerEntry>> timers;
	// Like timer slots, work items must outlive their handlers: Zephyr accesses
	// them again after return. Reuse idle slots and retain the pool across end().
	std::vector<std::unique_ptr<WorkerJob>> workerJobs;
	std::unordered_map<uint32_t, std::shared_ptr<FutureState>> futures;

	struct k_msgq callbackQueue;
	std::vector<char> callbackQueueStorage;
	volatile bool callbackQueueReady = false;

	// Atomic: also updated from interrupt context by post().
	std::atomic<uint32_t> droppedCallbacks{0};
	std::atomic<bool> dropWarned{false};
	std::atomic<bool> notRunningWarned{false};

	mutable RuntimeMutex mutex;
};

RuntimeState& rt() {
	static RuntimeState s;
	return s;
}

// Something could not be queued: count it and warn once on the console.
// ISR-safe.
void noteDropped(RuntimeState& state) {
	state.droppedCallbacks.fetch_add(1, std::memory_order_relaxed);
	if (!state.dropWarned.exchange(true)) {
		printk("RunAsyncEvents: queue full, events or callbacks dropped "
					 "(call update() more often or increase eventQueueCapacity)\n");
	}
}

// An API was used while the runtime is stopped: warn once on the console.
void noteNotRunning(RuntimeState& state) {
	if (!state.notRunningWarned.exchange(true)) {
		printk("RunAsyncEvents: runtime not running, call Events.begin() first\n");
	}
}

// Stops a timer and frees its slot. If its handler is running right now, it is
// waiting for the mutex (the system work queue is cooperative, so it cannot be
// preempted after releasing it): the slot stays reserved until the handler
// sees the cancellation, so it is never reused under a running handler.
void releaseTimerLocked(TimerEntry& timer) {
	const int busy = k_work_cancel_delayable(&timer.work);
	timer.cancelled = true;
	timer.active = false;
	timer.callback = nullptr;
	timer.pending = (busy & K_WORK_RUNNING) != 0;
}

bool pushCallbackLocked(RuntimeState& state, std::function<void()> callback) {
	if (!state.callbackQueueReady) {
		return false;
	}

	void* rawPayload = k_malloc(sizeof(CallbackPayload));
	if (rawPayload == nullptr) {
		noteDropped(state);
		return false;
	}

	auto* payload = new (rawPayload) CallbackPayload{std::move(callback)};
	QueuedCallback queued;
	queued.invoke = invokeCallbackPayload;
	queued.destroy = destroyCallbackPayload;
	queued.context = payload;

	if (k_msgq_put(&state.callbackQueue, &queued, K_NO_WAIT) != 0) {
		destroyCallbackPayload(payload);
		noteDropped(state);
		return false;
	}

	return true;
}

void drainCallbackQueueLocked(RuntimeState& state) {
	if (!state.callbackQueueReady) {
		return;
	}

	QueuedCallback queued;
	while (k_msgq_get(&state.callbackQueue, &queued, K_NO_WAIT) == 0) {
		if (queued.destroy != nullptr && queued.context != nullptr) {
			queued.destroy(queued.context);
		}
	}
}

void timerWorkHandler(struct k_work* work) {
	auto* delayable = k_work_delayable_from_work(work);
	auto* timer = CONTAINER_OF(delayable, TimerEntry, work);
	auto& state = rt();

	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!timer->pending) {
		return;
	}

	if (!state.running || !timer->active || timer->cancelled ||
				timer->generation != state.timerGeneration) {
		timer->pending = false;
		timer->active = false;
		timer->cancelled = true;
		timer->callback = nullptr;
		return;
	}

	(void)pushCallbackLocked(state, timer->callback);

	if (timer->repeat) {
		const int rc = k_work_reschedule_for_queue(
				&k_sys_work_q, &timer->work, K_MSEC(timer->periodMs));
		if (rc < 0) {
			timer->pending = false;
			timer->active = false;
			timer->cancelled = true;
			timer->callback = nullptr;
		}
		return;
	}

	timer->pending = false;
	timer->active = false;
	timer->cancelled = true;
	timer->callback = nullptr;
}

void queueFutureCallbacksLocked(RuntimeState& state, const std::shared_ptr<FutureState>& fs) {
	const bool runSuccess = fs->ready && !fs->hasError && !fs->cancelled;
	const bool runError = fs->ready && (fs->hasError || fs->cancelled);

	std::shared_ptr<std::any> payload;
	if (runSuccess) {
		payload = std::make_shared<std::any>(fs->value);
	}
	Error err = fs->error;

	auto successHandlers = std::move(fs->onSuccess);
	auto errorHandlers = std::move(fs->onError);
	auto finallyHandlers = std::move(fs->onFinally);

	fs->onSuccess.clear();
	fs->onError.clear();
	fs->onFinally.clear();

	if (runSuccess) {
		for (auto& cb : successHandlers) {
			(void)pushCallbackLocked(state, [cb = std::move(cb), payload]() { cb(*payload); });
		}
	}

	if (runError) {
		for (auto& cb : errorHandlers) {
			(void)pushCallbackLocked(state, [cb = std::move(cb), err]() { cb(err); });
		}
	}

	for (auto& cb : finallyHandlers) {
		(void)pushCallbackLocked(state, std::move(cb));
	}
}

// Runs the listeners of one event in the calling (sketch) context.
void dispatchEvent(RuntimeState& state, size_t eventTypeId, const void* eventData) {
	std::vector<std::function<void(const void*)>> toRun;

	{
		LockGuard<RuntimeMutex> lock(state.mutex);
		if (!state.running) {
			return;
		}

		bool anyOnce = false;
		for (auto& h : state.handlers) {
			if (h.eventTypeId != eventTypeId) {
				continue;
			}
			toRun.push_back(h.handler);
			anyOnce = anyOnce || h.once;
		}

		if (anyOnce) {
			state.handlers.erase(
					std::remove_if(state.handlers.begin(), state.handlers.end(),
												 [eventTypeId](const HandlerEntry& h) {
													 return h.once && h.eventTypeId == eventTypeId;
												 }),
					state.handlers.end());
		}
	}

	for (auto& fn : toRun) {
		fn(eventData);
	}
}

// Destroying a future state may destroy user handlers that own Future handles,
// whose release looks the map up again: empty the map before destroying them.
void clearFuturesLocked(RuntimeState& state) {
	auto old = std::move(state.futures);
	state.futures.clear();
	old.clear();
}

}  // namespace

const char* toString(ErrorCode code) {
	switch (code) {
		case ErrorCode::None:
			return "None";
		case ErrorCode::Timeout:
			return "Timeout";
		case ErrorCode::Cancelled:
			return "Cancelled";
		case ErrorCode::QueueFull:
			return "QueueFull";
		case ErrorCode::InvalidState:
			return "InvalidState";
		case ErrorCode::Network:
			return "Network";
		case ErrorCode::Internal:
			return "Internal";
	}
	return "Unknown";
}

Result<void> Result<void>::ok() {
	Result<void> out;
	out.ok_ = true;
	return out;
}

Result<void> Result<void>::err(Error error) {
	Result<void> out;
	out.ok_ = false;
	out.error_ = std::move(error);
	return out;
}

bool Result<void>::isOk() const {
	return ok_;
}

const Error& Result<void>::error() const {
	return error_;
}

Future<void>::Future(uint32_t token) : token_(token) {
	Runtime::instance().futureRetain(token_, false);
}

Future<void>::Future(const Future& other) : token_(other.token_) {
	Runtime::instance().futureRetain(token_, false);
}

Future<void>::Future(Future&& other) noexcept : token_(other.token_) {
	other.token_ = 0;
}

Future<void>& Future<void>::operator=(const Future& other) {
	if (this != &other) {
		Runtime::instance().futureRetain(other.token_, false);
		Runtime::instance().futureRelease(token_, false);
		token_ = other.token_;
	}
	return *this;
}

Future<void>& Future<void>::operator=(Future&& other) noexcept {
	if (this != &other) {
		Runtime::instance().futureRelease(token_, false);
		token_ = other.token_;
		other.token_ = 0;
	}
	return *this;
}

Future<void>::~Future() {
	Runtime::instance().futureRelease(token_, false);
}

Future<void>& Future<void>::onDone(SuccessHandler onSuccess) {
	Runtime::instance().futureOnSuccess(token_, [handler = std::move(onSuccess)](const std::any&) {
		handler();
	});
	return *this;
}

Future<void>& Future<void>::onError(ErrorHandler onError) {
	Runtime::instance().futureOnError(token_, std::move(onError));
	return *this;
}

Future<void>& Future<void>::onFinish(FinallyHandler onFinally) {
	Runtime::instance().futureOnFinally(token_, std::move(onFinally));
	return *this;
}

Future<void>& Future<void>::withTimeout(uint32_t timeoutMs) {
	Runtime::instance().futureSetTimeout(token_, timeoutMs);
	return *this;
}

bool Future<void>::cancel() {
	return Runtime::instance().futureCancel(token_);
}

bool Future<void>::isReady() const {
	return Runtime::instance().futureIsReady(token_);
}

bool Future<void>::hasError() const {
	return Runtime::instance().futureHasError(token_);
}

bool Future<void>::isCancelled() const {
	return Runtime::instance().futureIsCancelled(token_);
}

bool Future<void>::tryGet(Result<void>& out) const {
	std::any value;
	Error error;
	bool hasError = false;
	if (!Runtime::instance().futureTryGetAny(token_, value, error, hasError)) {
		return false;
	}

	if (hasError) {
		out = Result<void>::err(std::move(error));
	} else {
		out = Result<void>::ok();
	}
	return true;
}

Deferred<void>::Deferred(uint32_t token) : token_(token) {
	Runtime::instance().futureRetain(token_, true);
}

Deferred<void>::Deferred(const Deferred& other) : token_(other.token_) {
	Runtime::instance().futureRetain(token_, true);
}

Deferred<void>::Deferred(Deferred&& other) noexcept : token_(other.token_) {
	other.token_ = 0;
}

Deferred<void>& Deferred<void>::operator=(const Deferred& other) {
	if (this != &other) {
		Runtime::instance().futureRetain(other.token_, true);
		Runtime::instance().futureRelease(token_, true);
		token_ = other.token_;
	}
	return *this;
}

Deferred<void>& Deferred<void>::operator=(Deferred&& other) noexcept {
	if (this != &other) {
		Runtime::instance().futureRelease(token_, true);
		token_ = other.token_;
		other.token_ = 0;
	}
	return *this;
}

Deferred<void>::~Deferred() {
	Runtime::instance().futureRelease(token_, true);
}

bool Deferred<void>::resolve() {
	return Runtime::instance().futureResolveAny(token_, std::any());
}

bool Deferred<void>::reject(Error error) {
	return Runtime::instance().futureReject(token_, std::move(error));
}

bool Deferred<void>::isCancelled() const {
	return Runtime::instance().futureIsAbandoned(token_);
}

Runtime& Runtime::instance() {
	static Runtime singleton;
	return singleton;
}

Runtime::Runtime() = default;

bool Runtime::begin(const Config& config) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	drainCallbackQueueLocked(state);

	state.config = config;
	if (state.config.eventQueueCapacity == 0) {
		state.config.eventQueueCapacity = 1;
	}
	if (state.config.workerQueueCapacity == 0) {
		state.config.workerQueueCapacity = 1;
	}
	if (state.config.workerThreadCount == 0) {
		state.config.workerThreadCount = 1;
	}

	state.workerQueueCount = static_cast<size_t>(state.config.workerThreadCount);
	if (state.workerQueueCount > kMaxWorkerThreads) {
		state.workerQueueCount = kMaxWorkerThreads;
	}
	state.nextWorkerQueue = 0;

	// Workers run at the priority of the sketch thread calling begin(), and
	// preemptible: a job that computes without sleeping is time-sliced with
	// loop() instead of starving it, as a cooperative thread would.
	int workerPriority = k_thread_priority_get(k_current_get());
	if (workerPriority < 0) {
		workerPriority = K_PRIO_PREEMPT(0);
	}

	for (size_t i = 0; i < state.workerQueueCount; ++i) {
		if (g_workerQueueStarted[i]) {
			k_thread_priority_set(k_work_queue_thread_get(&g_workerQueues[i]), workerPriority);
			continue;
		}
		k_work_queue_start(&g_workerQueues[i], g_workerStacks[i],
									 K_THREAD_STACK_SIZEOF(g_workerStacks[i]),
									 workerPriority, nullptr);
		g_workerQueueStarted[i] = true;
	}

	const size_t msgSize = sizeof(QueuedCallback);
	state.callbackQueueStorage.assign(state.config.eventQueueCapacity * msgSize, 0);
	k_msgq_init(&state.callbackQueue, state.callbackQueueStorage.data(), msgSize,
						state.config.eventQueueCapacity);
	state.callbackQueueReady = true;

	if (state.timerGeneration == 0) {
		state.timerGeneration = 1;
	} else {
		++state.timerGeneration;
		if (state.timerGeneration == 0) {
			state.timerGeneration = 1;
		}
	}

	if (state.config.maxTimers == 0) {
		state.config.maxTimers = 1;
	}

	// Timer slots are never destroyed: their work items may still be queued or
	// running on the system work queue. The pool only grows, and maxTimers
	// limits how many slots are used.
	for (auto& timer : state.timers) {
		releaseTimerLocked(*timer);
		timer->id = 0;
		timer->periodMs = 0;
		timer->repeat = false;
		timer->generation = state.timerGeneration;
	}
	while (state.timers.size() < state.config.maxTimers) {
		auto timer = std::make_unique<TimerEntry>();
		timer->generation = state.timerGeneration;
		k_work_init_delayable(&timer->work, timerWorkHandler);
		state.timers.push_back(std::move(timer));
	}

	state.droppedCallbacks = 0;
	state.dropWarned = false;
	state.notRunningWarned = false;
	state.running = true;
	// Ids and tokens keep counting across begin()/end() so that handles from a
	// previous session never alias new subscriptions, timers or futures.
	state.handlers.clear();
	clearFuturesLocked(state);
	return true;
}

void Runtime::end() {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	state.running = false;
	state.handlers.clear();
	for (auto& timer : state.timers) {
		releaseTimerLocked(*timer);
	}
	// Queued jobs survive end(). Keep their slots counted until a worker
	// starts them, including if begin() starts a new session in the meantime.
	clearFuturesLocked(state);
	drainCallbackQueueLocked(state);
}

uint32_t Runtime::droppedCallbacks() const {
	return rt().droppedCallbacks.load(std::memory_order_relaxed);
}

bool Runtime::isRunning() const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	return state.running;
}

void Runtime::update(uint32_t budgetMs) {
	auto& state = rt();
	const uint64_t startedAt = nowMs();

	{
		LockGuard<RuntimeMutex> lock(state.mutex);
		if (!state.running) {
			return;
		}

		const uint64_t now = nowMs();

		// Collect first: dispatching may destroy handlers whose captured Future
		// handles modify the map, which must not happen while iterating it.
		std::vector<std::shared_ptr<FutureState>> expired;
		for (auto& item : state.futures) {
			auto& fs = item.second;
			if (fs && !fs->ready && fs->timeoutAtMs != 0 && fs->timeoutAtMs <= now) {
				expired.push_back(fs);
			}
		}

		for (auto& fs : expired) {
			fs->ready = true;
			fs->hasError = true;
			fs->cancelled = false;
			fs->abandoned = true;
			fs->error.code = ErrorCode::Timeout;
			fs->error.message = "future timeout";
			queueFutureCallbacksLocked(state, fs);
		}

	}

	while (true) {
		QueuedCallback queued;
		{
			LockGuard<RuntimeMutex> lock(state.mutex);
			if (!state.callbackQueueReady ||
					k_msgq_get(&state.callbackQueue, &queued, K_NO_WAIT) != 0) {
				break;
			}
		}

		if (queued.eventTypeId != 0) {
			dispatchEvent(state, queued.eventTypeId,
										queued.context != nullptr ? queued.context : queued.inlineEvent);
		} else if (queued.invoke != nullptr && queued.context != nullptr) {
			queued.invoke(queued.context);
		}
		if (queued.destroy != nullptr && queued.context != nullptr) {
			queued.destroy(queued.context);
		}

		if (budgetMs > 0 && (nowMs() - startedAt) >= budgetMs) {
			break;
		}
	}

	// loop() usually spins without sleeping: let workers of the same priority
	// run even when time slicing is disabled.
	k_yield();
}

Subscription Runtime::registerHandler(size_t eventTypeId, RawEventHandler handler, bool once) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running) {
		noteNotRunning(state);
		return {};
	}

	HandlerEntry entry;
	entry.id = state.nextSubscriptionId++;
	entry.eventTypeId = eventTypeId;
	entry.handler = std::move(handler);
	entry.once = once;
	state.handlers.push_back(std::move(entry));
	return Subscription{state.handlers.back().id};
}

bool Runtime::inIsr() {
	return k_is_in_isr();
}

bool Runtime::postInline(size_t eventTypeId, const void* eventData, size_t eventSize) {
	// No mutex here: this path must work from interrupt handlers. k_msgq is
	// ISR-safe and the flags are only changed by begin()/end().
	auto& state = rt();
	if (!state.running || !state.callbackQueueReady || eventSize > kInlineEventSize) {
		noteNotRunning(state);
		return false;
	}

	QueuedCallback queued;
	queued.eventTypeId = eventTypeId;
	memcpy(queued.inlineEvent, eventData, eventSize);
	if (k_msgq_put(&state.callbackQueue, &queued, K_NO_WAIT) != 0) {
		noteDropped(state);
		return false;
	}
	return true;
}

bool Runtime::postOwned(size_t eventTypeId, void* eventData, void (*destroy)(void*)) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running || !state.callbackQueueReady) {
		destroy(eventData);
		noteNotRunning(state);
		return false;
	}

	QueuedCallback queued;
	queued.eventTypeId = eventTypeId;
	queued.context = eventData;
	queued.destroy = destroy;
	if (k_msgq_put(&state.callbackQueue, &queued, K_NO_WAIT) != 0) {
		destroy(eventData);
		noteDropped(state);
		return false;
	}
	return true;
}

bool Runtime::unlisten(Subscription subscription) {
	if (!subscription) {
		return false;
	}

	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = std::find_if(state.handlers.begin(), state.handlers.end(),
												 [&](const HandlerEntry& h) { return h.id == subscription.id; });
	if (it == state.handlers.end()) {
		return false;
	}

	state.handlers.erase(it);
	return true;
}

uint32_t Runtime::after(uint32_t delayMs, std::function<void()> callback) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running) {
		noteNotRunning(state);
		return 0;
	}

	const size_t usable = std::min(state.timers.size(), state.config.maxTimers);
	for (size_t i = 0; i < usable; ++i) {
		auto& timer = state.timers[i];
		if (timer->active || timer->pending) {
			continue;
		}

		timer->id = state.nextTimerId++;
		timer->periodMs = delayMs;
		timer->repeat = false;
		timer->cancelled = false;
		timer->active = true;
		timer->pending = true;
		timer->generation = state.timerGeneration;
		timer->callback = std::move(callback);

		const int rc = k_work_schedule_for_queue(&k_sys_work_q, &timer->work, K_MSEC(delayMs));
		if (rc < 0) {
			timer->cancelled = true;
			timer->active = false;
			timer->pending = false;
			timer->callback = nullptr;
			return 0;
		}

		return timer->id;
	}

	return 0;
}

uint32_t Runtime::every(uint32_t periodMs, std::function<void()> callback) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running) {
		noteNotRunning(state);
		return 0;
	}
	if (periodMs == 0) {
		return 0;
	}

	const size_t usable = std::min(state.timers.size(), state.config.maxTimers);
	for (size_t i = 0; i < usable; ++i) {
		auto& timer = state.timers[i];
		if (timer->active || timer->pending) {
			continue;
		}

		timer->id = state.nextTimerId++;
		timer->periodMs = periodMs;
		timer->repeat = true;
		timer->cancelled = false;
		timer->active = true;
		timer->pending = true;
		timer->generation = state.timerGeneration;
		timer->callback = std::move(callback);

		const int rc = k_work_schedule_for_queue(&k_sys_work_q, &timer->work, K_MSEC(periodMs));
		if (rc < 0) {
			timer->cancelled = true;
			timer->active = false;
			timer->pending = false;
			timer->callback = nullptr;
			return 0;
		}

		return timer->id;
	}

	return 0;
}

bool Runtime::cancelTimer(uint32_t timerId) {
	if (timerId == 0) {
		return false;
	}

	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	for (auto& timer : state.timers) {
		if (timer->active && timer->id == timerId) {
			releaseTimerLocked(*timer);
			return true;
		}
	}
	return false;
}

Future<void> Runtime::runAsync(std::function<void(Deferred<void>)> start) {
	return createDeferred<void>(std::move(start));
}

void Runtime::futureOnSuccess(uint32_t token, std::function<void(const std::any&)> onSuccess) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second) {
		return;
	}

	auto& fs = it->second;
	if (fs->ready && !fs->hasError && !fs->cancelled) {
		auto payload = std::make_shared<std::any>(fs->value);
		(void)pushCallbackLocked(state,
				[cb = std::move(onSuccess), payload]() mutable { cb(*payload); });
		return;
	}

	if (!fs->ready) {
		fs->onSuccess.push_back(std::move(onSuccess));
	}
}

void Runtime::futureOnError(uint32_t token, std::function<void(const Error&)> onError) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second) {
		return;
	}

	auto& fs = it->second;
	if (fs->ready && (fs->hasError || fs->cancelled)) {
		const Error err = fs->error;
		(void)pushCallbackLocked(state, [cb = std::move(onError), err]() { cb(err); });
		return;
	}

	if (!fs->ready) {
		fs->onError.push_back(std::move(onError));
	}
}

void Runtime::futureOnFinally(uint32_t token, std::function<void()> onFinally) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second) {
		return;
	}

	auto& fs = it->second;
	if (fs->ready) {
		(void)pushCallbackLocked(state, std::move(onFinally));
		return;
	}

	fs->onFinally.push_back(std::move(onFinally));
}

void Runtime::futureSetTimeout(uint32_t token, uint32_t timeoutMs) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second || it->second->ready) {
		return;
	}

	if (timeoutMs == 0) {
		it->second->timeoutAtMs = 0;
	} else {
		it->second->timeoutAtMs = nowMs() + timeoutMs;
	}
}

bool Runtime::futureCancel(uint32_t token) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second || it->second->ready) {
		return false;
	}

	auto& fs = it->second;
	fs->ready = true;
	fs->cancelled = true;
	fs->abandoned = true;
	fs->hasError = true;
	fs->error.code = ErrorCode::Cancelled;
	fs->error.message = "future cancelled";
	queueFutureCallbacksLocked(state, fs);
	return true;
}

bool Runtime::futureIsReady(uint32_t token) const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	return it != state.futures.end() && it->second && it->second->ready;
}

bool Runtime::futureHasError(uint32_t token) const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	return it != state.futures.end() && it->second && it->second->ready && it->second->hasError;
}

bool Runtime::futureIsCancelled(uint32_t token) const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	return it != state.futures.end() && it->second && it->second->cancelled;
}

bool Runtime::futureIsAbandoned(uint32_t token) const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	// A future that no longer exists is not wanted by anyone either.
	return it == state.futures.end() || !it->second || it->second->abandoned;
}

void Runtime::futureRetain(uint32_t token, bool deferred) {
	if (token == 0) {
		return;
	}

	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second) {
		return;
	}

	if (deferred) {
		++it->second->deferredRefs;
	} else {
		++it->second->futureRefs;
	}
}

void Runtime::futureRelease(uint32_t token, bool deferred) {
	if (token == 0) {
		return;
	}

	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second) {
		return;
	}

	auto fs = it->second;
	uint32_t& refs = deferred ? fs->deferredRefs : fs->futureRefs;
	if (refs > 0) {
		--refs;
	}

	// The last Deferred went away without resolving: nobody can complete this
	// future anymore, so fail it instead of leaving it pending forever.
	if (deferred && fs->deferredRefs == 0 && !fs->ready) {
		fs->ready = true;
		fs->hasError = true;
		fs->error.code = ErrorCode::InvalidState;
		fs->error.message = "deferred dropped without resolve or reject";
		queueFutureCallbacksLocked(state, fs);
	}

	// Queued callbacks hold their own copies of handlers and payload.
	if (fs->futureRefs == 0 && fs->deferredRefs == 0) {
		// Dispatching may destroy captured Future handles and recursively erase
		// this entry. Look it up by token instead of reusing the old iterator.
		state.futures.erase(token);
	}
}

bool Runtime::futureTryGetAny(uint32_t token, std::any& outValue, Error& outError,
															bool& outHasError) const {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second || !it->second->ready) {
		return false;
	}

	outHasError = it->second->hasError;
	if (outHasError) {
		outError = it->second->error;
	} else {
		outValue = it->second->value;
	}
	return true;
}

bool Runtime::futureResolveAny(uint32_t token, std::any value) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second || it->second->ready) {
		return false;
	}

	auto& fs = it->second;
	fs->ready = true;
	fs->cancelled = false;
	fs->hasError = false;
	fs->value = std::move(value);
	queueFutureCallbacksLocked(state, fs);
	return true;
}

bool Runtime::futureReject(uint32_t token, Error error) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	auto it = state.futures.find(token);
	if (it == state.futures.end() || !it->second || it->second->ready) {
		return false;
	}

	auto& fs = it->second;
	fs->ready = true;
	fs->cancelled = false;
	fs->hasError = true;
	fs->error = std::move(error);
	queueFutureCallbacksLocked(state, fs);
	return true;
}

uint32_t Runtime::allocFutureToken() {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running) {
		noteNotRunning(state);
		return 0;
	}

	uint32_t token = state.nextFutureToken++;
	if (token == 0) {
		token = state.nextFutureToken++;
	}

	auto fs = std::make_shared<FutureState>();
	if (state.config.defaultTimeoutMs > 0) {
		fs->timeoutAtMs = nowMs() + state.config.defaultTimeoutMs;
	}
	state.futures.emplace(token, std::move(fs));
	return token;
}

bool Runtime::enqueue(std::function<void()> callback) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running) {
		return false;
	}

	return pushCallbackLocked(state, std::move(callback));
}

bool Runtime::enqueueWorker(std::function<void()> callback) {
	auto& state = rt();
	LockGuard<RuntimeMutex> lock(state.mutex);
	if (!state.running || state.workerQueueCount == 0 ||
			state.pendingWorkerJobs >= state.config.workerQueueCapacity) {
		return false;
	}

	WorkerJob* job = nullptr;
	for (auto& slot : state.workerJobs) {
		// Only probe completed callbacks: cancel must never remove queued jobs.
		// k_work_cancel() returns the remaining busy flags and is exported by
		// Arduino's Zephyr firmware, including versions without k_work_busy_get.
		if (slot->completed.load(std::memory_order_acquire) &&
				k_work_cancel(&slot->work) == 0) {
			job = slot.get();
			break;
		}
	}
	if (job == nullptr) {
		auto slot = std::unique_ptr<WorkerJob>(new (std::nothrow) WorkerJob{});
		if (!slot) {
			return false;
		}
		k_work_init(&slot->work, workerJobHandler);
		job = slot.get();
		state.workerJobs.push_back(std::move(slot));
	}

	const uint32_t queueIndex = state.nextWorkerQueue++ % state.workerQueueCount;
	++state.pendingWorkerJobs;
	job->completed.store(false, std::memory_order_relaxed);
	// The job leaves the queue when a worker starts it.
	job->callback = [&state, callback = std::move(callback)]() mutable {
		{
			LockGuard<RuntimeMutex> lock(state.mutex);
			--state.pendingWorkerJobs;
		}
		callback();
	};

	if (k_work_submit_to_queue(&g_workerQueues[queueIndex], &job->work) < 0) {
		job->callback = nullptr;
		job->completed.store(true, std::memory_order_release);
		--state.pendingWorkerJobs;
		return false;
	}

	return true;
}

}  // namespace arduino_events

