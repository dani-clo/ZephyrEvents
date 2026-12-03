// Three async requests: one succeeds, one times out (withTimeout) and one is
// cancelled (cancel). Each "request" is simulated with a timer that resolves
// its Deferred later; a late resolve is skipped because isCancelled() is true.
//
// Expected Serial Monitor output:
//   Cancel request result: cancelled
//   Error code = Cancelled
//   Message = future cancelled
//   Future finished
//   Success value = 42
//   Future finished
//   Error code = Timeout
//   Message = future timeout
//   Future finished

#include <RunAsyncEvents.h>

using namespace arduino_events;

Deferred<int> successDeferred;
Deferred<int> timeoutDeferred;
Deferred<int> cancelDeferred;

Future<int> successFuture;
Future<int> timeoutFuture;
Future<int> cancelFuture;

void completeSuccessRequest() {
  if (!successDeferred.isCancelled()) {
    successDeferred.resolve(42);
  }
}

void completeLateRequest() {
  if (!timeoutDeferred.isCancelled()) {
    timeoutDeferred.resolve(7);
  }
}

void completeCancellableRequest() {
  if (!cancelDeferred.isCancelled()) {
    cancelDeferred.resolve(99);
  }
}

void startSuccess(Deferred<int> d) {
  successDeferred = d;
  Events.after(300, completeSuccessRequest);
}

void startTimeout(Deferred<int> d) {
  timeoutDeferred = d;
  Events.after(1500, completeLateRequest);
}

void startCancelable(Deferred<int> d) {
  cancelDeferred = d;
  Events.after(1000, completeCancellableRequest);
}

void cancelRequestNow() {
  bool ok = cancelFuture.cancel();
  Serial.print("Cancel request result: ");
  Serial.println(ok ? "cancelled" : "not cancelled");
}

void onSuccessValue(const int& value) {
  Serial.print("Success value = ");
  Serial.println(value);
}

void onTimeoutValue(const int& value) {
  Serial.print("Timeout future value (unexpected) = ");
  Serial.println(value);
}

void onCancelValue(const int& value) {
  Serial.print("Cancel future value (unexpected) = ");
  Serial.println(value);
}

void onFutureError(const Error& err) {
  Serial.print("Error code = ");
  Serial.println(toString(err.code));
  Serial.print("Message = ");
  Serial.println(err.message);
}

void onDone() {
  Serial.println("Future finished");
}

void setup() {
  Serial.begin(115200);
  while (!Serial && millis() < 3000) {
    // Wait up to 3 s for the Serial Monitor, so the first messages are not lost.
  }

  Config cfg;
  cfg.eventQueueCapacity = 24;
  cfg.maxTimers = 8;
  Events.begin(cfg);

  successFuture = Events.runAsync<int>(startSuccess);
  successFuture.onDone(onSuccessValue).onError(onFutureError).onFinish(onDone);

  timeoutFuture = Events.runAsync<int>(startTimeout);
  timeoutFuture.withTimeout(500).onDone(onTimeoutValue).onError(onFutureError).onFinish(onDone);

  cancelFuture = Events.runAsync<int>(startCancelable);
  cancelFuture.onDone(onCancelValue).onError(onFutureError).onFinish(onDone);
  Events.after(200, cancelRequestNow);
}

void loop() {
  Events.update();
}
