// WiFi workflow with events, plus HTTP requests run in the background with
// runAsync. The HTTP request is simulated: replace the body of httpGetAsync()
// with a real blocking HTTP call (e.g. ArduinoHttpClient).
//
// Expected Serial Monitor output:
//   Connecting to WiFi: <your SSID>
//   WiFi connected: <your SSID>
//   HTTP status: 200
//   Body: {"device":"zephyr","ok":true}
//   Request completed
//   Health status: 200          <- every 10 s

#include <RunAsyncEvents.h>
#include <WiFi.h>

#include "arduino_secrets.h"
///////please enter your sensitive data in the Secret tab/arduino_secrets.h
char ssid[] = SECRET_SSID;  // your network SSID (name)
char pass[] = SECRET_PASS;  // your network password (use for WPA, or use as key for WEP)

using namespace arduino_events;

struct HttpLikeResponse {
  int status = -1;
  String body;
};

struct WifiConnected {
  String ssid;
};

Subscription wifiSub;
Future<HttpLikeResponse> pending;
uint32_t wifiPollTimerId = 0;
bool wifiConnectedEventSent = false;

void onTelemetrySuccess(const HttpLikeResponse& res) {
  Serial.print("HTTP status: ");
  Serial.println(res.status);
  Serial.print("Body: ");
  Serial.println(res.body);
}

void onTelemetryError(const Error& err) {
  Serial.print("HTTP error: ");
  Serial.println(toString(err.code));
  Serial.print("Message: ");
  Serial.println(err.message);
}

void onRequestCompleted() {
  Serial.println("Request completed");
}

void onHealthSuccess(const HttpLikeResponse& res) {
  Serial.print("Health status: ");
  Serial.println(res.status);
}

void onHealthError(const Error& err) {
  Serial.print("Health check failed: ");
  Serial.println(toString(err.code));
}

// Example adapter: each call starts its own request, so requests can overlap.
// The lambda runs on a background worker thread; url is copied into it.
// If the request takes longer than timeoutMs, the future fails with Timeout.
Future<HttpLikeResponse> httpGetAsync(const String& url, uint32_t timeoutMs = 5000) {
  return Events.runAsync<HttpLikeResponse>([url](Deferred<HttpLikeResponse> request) {
           // Simulated network delay: a real blocking HTTP call goes here.
           delay(200);

           if (request.isCancelled()) {
             return;  // timed out or cancelled meanwhile: nobody waits for it
           }

           if (url.length() == 0) {
             Error err;
             err.code = ErrorCode::InvalidState;
             err.message = "empty URL";
             request.reject(err);
             return;
           }

           HttpLikeResponse response;
           response.status = 200;
           response.body = "{\"device\":\"zephyr\",\"ok\":true}";
           request.resolve(response);
         })
      .withTimeout(timeoutMs);
}

void onWifiConnected(const WifiConnected& ev) {
  Serial.print("WiFi connected: ");
  Serial.println(ev.ssid);

  pending = httpGetAsync("https://api.example.com/telemetry", 2000)
                .onDone(onTelemetrySuccess)
                .onError(onTelemetryError)
                .onFinish(onRequestCompleted);
}

void emitWifiConnected() {
  WifiConnected ev;
  ev.ssid = WiFi.SSID();
  Events.post(ev);
}

void checkWifiConnection() {
  if (wifiConnectedEventSent) {
    return;
  }

  if (WiFi.status() == WL_CONNECTED) {
    wifiConnectedEventSent = true;
    if (wifiPollTimerId != 0) {
      Events.cancelTimer(wifiPollTimerId);
      wifiPollTimerId = 0;
    }
    emitWifiConnected();
  }
}

void runHealthCheck() {
  httpGetAsync("https://api.example.com/health", 3000)
      .onDone(onHealthSuccess)
      .onError(onHealthError);
}

void setup() {
  Serial.begin(115200);
  while (!Serial && millis() < 3000) {
    // Wait up to 3 s for the Serial Monitor, so the first messages are not lost.
  }

  Config cfg;
  cfg.eventQueueCapacity = 32;
  cfg.workerThreadCount = 1;
  Events.begin(cfg);

  wifiSub = Events.listen<WifiConnected>(onWifiConnected);

  Serial.print("Connecting to WiFi: ");
  Serial.println(ssid);
  WiFi.begin(ssid, pass);

  // Poll connection state and emit WifiConnected only when really connected.
  wifiPollTimerId = Events.every(500, checkWifiConnection);

  // Periodic async workflow example.
  Events.every(10000, runHealthCheck);
}

void loop() {
  // All callbacks are dispatched here without user-managed threads.
  Events.update();
}
