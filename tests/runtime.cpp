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

int main() {
  testReentrantFutureRelease();
  std::cout << "Runtime regressions passed\n";
}
