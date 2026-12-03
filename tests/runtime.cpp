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
  work->handler(work);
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

int main() {
  testReentrantFutureRelease();
  testWorkerLimitAcrossRestart();
  std::cout << "Runtime regressions passed\n";
}
