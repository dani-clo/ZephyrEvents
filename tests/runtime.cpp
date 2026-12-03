// Deterministic host regressions. The Zephyr stubs only model queues and locks;
// scheduling and hardware behavior are checked separately on a board.
#include "../RunAsyncEvents.cpp"
#include <cassert>
#include <iostream>

using namespace arduino_events;

static void runNextWorker() {
  assert(!jobs.empty());
  auto* work = jobs.front();
  jobs.pop_front();
  work->busy = K_WORK_RUNNING;
  work->handler(work);
  // Zephyr still accesses the work item after the handler has returned.
  work->busy = 0;
}

static void testReentrantFutureRelease() {
  Events.begin();
  auto future = Events.runAsync<int>([](Deferred<int>) {});
  future.onDone([future](const int&) {});
  future = {};
  runNextWorker();
  assert(rt().futures.empty());
  Events.end();
}

static void testWorkerLimitAcrossRestart() {
  Config config;
  config.workerQueueCapacity = 1;
  Events.begin(config);
  auto old = Events.runAsync<int>([](Deferred<int> d) { d.resolve(1); });
  Events.end();
  Events.begin(config);

  // The old work is still in Zephyr's queue and must occupy its slot until
  // it actually starts, even though its Future belongs to the old session.
  auto rejected = Events.runAsync<int>([](Deferred<int> d) { d.resolve(2); });
  Result<int> result;
  assert(rejected.tryGet(result));
  assert(result.error().code == ErrorCode::QueueFull);
  assert(jobs.size() == 1);
  runNextWorker();

  auto accepted = Events.runAsync<int>([](Deferred<int> d) { d.resolve(3); });
  auto full = Events.runAsync<int>([](Deferred<int> d) { d.resolve(4); });
  assert(full.tryGet(result));
  assert(result.error().code == ErrorCode::QueueFull);
  assert(jobs.size() == 1);
  runNextWorker();
  assert(accepted.tryGet(result));
  assert(result.isOk() && result.value() == 3);
  Events.update();
  Events.end();
}

static void testDroppedFutureCallbacks(bool reject, bool queueFull) {
  Config config;
  config.eventQueueCapacity = 1;
  Events.begin(config);
  int called = 0;
  auto future = Events.runAsync<int>([reject](Deferred<int> d) {
    if (reject) {
      Error error;
      error.code = ErrorCode::Internal;
      d.reject(error);
    } else {
      d.resolve(42);
    }
  });
  for (int i = 0; i < 5; ++i) {
    future.onDone([&](const int&) { ++called; });
    future.onError([&](const Error&) { ++called; });
    future.onFinish([&]() { ++called; });
  }
  if (queueFull) assert(Events.post(0));
  runNextWorker();
  assert(Events.droppedCallbacks() == (queueFull ? 10 : 9));
  Events.update();
  assert(called == (queueFull ? 0 : 1));
  Events.end();
}

static void testWorkerWorkLifetimeAndReuse() {
  Events.begin();
  Future<int> nested;
  k_work* running = nullptr;
  auto outer = Events.runAsync<int>([&](Deferred<int> d) {
    nested = Events.runAsync<int>([](Deferred<int> inner) { inner.resolve(2); });
    // The running work item cannot be reused, even after its callback moves out.
    assert(jobs.front() != running);
    d.resolve(1);
  });
  running = jobs.front();
  runNextWorker();
  auto* second = jobs.front();
  runNextWorker();
  Result<int> result;
  assert(outer.tryGet(result) && result.isOk() && result.value() == 1);
  assert(nested.tryGet(result) && result.isOk() && result.value() == 2);
  for (int i = 0; i < 100; ++i) {
    auto future = Events.runAsync<int>([](Deferred<int> d) { d.resolve(42); });
    // Completed work items are reusable; sequential jobs must not grow the pool.
    assert(jobs.front() == running || jobs.front() == second);
    runNextWorker();
    assert(future.tryGet(result) && result.isOk() && result.value() == 42);
  }
  Events.end();
}

int main() {
  testReentrantFutureRelease();
  testWorkerLimitAcrossRestart();
  testDroppedFutureCallbacks(false, false);
  testDroppedFutureCallbacks(true, false);
  testDroppedFutureCallbacks(false, true);
  testDroppedFutureCallbacks(true, true);
  testWorkerWorkLifetimeAndReuse();
  std::cout << "Runtime regressions passed\n";
}
