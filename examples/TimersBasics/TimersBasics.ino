// Timers: a periodic timer stopped after 5 ticks and a one-shot timer
// cancelled before it fires.
//
// Expected Serial Monitor output:
//   Heartbeat #1
//   One-shot cancelled before firing: yes
//   Heartbeat #2
//   ...
//   Heartbeat #5
//   Heartbeat timer cancelled: yes
// "One-shot timer fired" is never printed.

#include <RunAsyncEvents.h>

using namespace arduino_events;

uint32_t heartbeatTimerId = 0;
uint32_t oneShotTimerId = 0;
int heartbeatCount = 0;

void onOneShot() {
  Serial.println("One-shot timer fired");
}

void onHeartbeat() {
  heartbeatCount++;
  Serial.print("Heartbeat #");
  Serial.println(heartbeatCount);

  if (heartbeatCount >= 5) {
    bool ok = Events.cancelTimer(heartbeatTimerId);
    Serial.print("Heartbeat timer cancelled: ");
    Serial.println(ok ? "yes" : "no");
  }
}

void cancelOneShotBeforeFire() {
  bool ok = Events.cancelTimer(oneShotTimerId);
  Serial.print("One-shot cancelled before firing: ");
  Serial.println(ok ? "yes" : "no");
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

  oneShotTimerId = Events.after(3000, onOneShot);
  heartbeatTimerId = Events.every(1000, onHeartbeat);

  Events.after(1500, cancelOneShotBeforeFire);
}

void loop() {
  Events.update();
}
