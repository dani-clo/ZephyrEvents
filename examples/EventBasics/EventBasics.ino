// Events: two listeners for the same event, a one-time listener and unlisten().
//
// Expected Serial Monitor output:
//   Boot event (once), ok = true   <- once: the second BootDone has no listener
//   A: button count = 1
//   B: button count = 1
//   ...
//   A: button count = 4
//   B: button count = 4
//   Unsubscribe B: ok
//   A: button count = 5            <- from now on only A
//   A: button count = 6
//   ...

#include <RunAsyncEvents.h>

using namespace arduino_events;

struct ButtonPressed {
  int count;
};

struct BootDone {
  bool ok;
};

Subscription subA;
Subscription subB;
Subscription subOnce;

int buttonCounter = 0;

void onButtonA(const ButtonPressed& ev) {
  Serial.print("A: button count = ");
  Serial.println(ev.count);
}

void onButtonB(const ButtonPressed& ev) {
  Serial.print("B: button count = ");
  Serial.println(ev.count);
}

void onBootOnce(const BootDone& ev) {
  Serial.print("Boot event (once), ok = ");
  Serial.println(ev.ok ? "true" : "false");
}

void emitButtonEvent() {
  buttonCounter++;
  Events.post(ButtonPressed{buttonCounter});
}

void unsubscribeB() {
  bool removed = Events.unlisten(subB);
  Serial.print("Unsubscribe B: ");
  Serial.println(removed ? "ok" : "failed");
}

void emitBootAgain() {
  Events.post(BootDone{true});
}

void setup() {
  Serial.begin(115200);
  while (!Serial && millis() < 3000) {
    // Wait up to 3 s for the Serial Monitor, so the first messages are not lost.
  }

  Config cfg;
  cfg.eventQueueCapacity = 16;
  cfg.maxTimers = 8;
  Events.begin(cfg);

  subA = Events.listen<ButtonPressed>(onButtonA);
  subB = Events.listen<ButtonPressed>(onButtonB);
  subOnce = Events.listenOnce<BootDone>(onBootOnce);

  Events.post(BootDone{true});
  Events.post(BootDone{true});

  Events.every(1000, emitButtonEvent);
  Events.after(4500, unsubscribeB);
  Events.after(5500, emitBootAgain);
}

void loop() {
  Events.update();
}
