package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.locks.LockSupport;

/**
 * TASK PERIODIC, cu perioada T = periodMs: fiecare job citește senzorul și
 * publică valoarea pe topic-ul de telemetrie.
 *
 * Dacă temperatura depășește pragul, taskul NU tratează el alarma, ci doar
 * semnalează un eveniment în coada alarmEvents. Alarma este tratată de
 * taskul sporadic.
 */
public class PeriodicTelemetryTask implements Runnable {

    private final String deviceId;
    private final TemperatureSensor sensor;
    private final MqttConnection mqtt;
    private final BlockingQueue<Double> alarmEvents;

    // volatile: sunt citite aici, dar modificate de taskul aperiodic (alt thread)
    private volatile long periodMs = 2000;
    private volatile double threshold = 28.0;

    public PeriodicTelemetryTask(String deviceId, TemperatureSensor sensor, MqttConnection mqtt,
                                 BlockingQueue<Double> alarmEvents) {
        this.deviceId = deviceId;
        this.sensor = sensor;
        this.mqtt = mqtt;
        this.alarmEvents = alarmEvents;
    }

    @Override
    public void run() {
        // Grila de eliberări r_k = r_0 + k*T, pe timp monoton (nanoTime).
        // Așteptare ABSOLUTĂ: se așteaptă până la momentul next, nu un sleep(T)
        // după job, deci timpul de calcul și întârzierile nu se acumulează (nu apare derivă).
        long next = System.nanoTime();
        while (!Thread.currentThread().isInterrupted()) {
            try {
                sleepUntil(next);
            } catch (InterruptedException e) {
                return;
            }

            // --- începutul jobului ---
            long latenessUs = (System.nanoTime() - next) / 1000;   // întârzierea față de grilă
            double t = sensor.read();
            mqtt.publish(Config.telemetryTopic(deviceId),
                    deviceId + ";" + System.currentTimeMillis() + ";" + String.format(Locale.US, "%.2f", t));
            System.out.printf(Locale.US, "[periodic] T=%.2f  întârziere=%d us%n", t, latenessUs);

            if (t > threshold) {
                alarmEvents.offer(t);   // taskul periodic doar semnalează; alarma o tratează taskul sporadic
            }
            // --- sfârșitul jobului ---

            // periodMs poate fi schimbat de SET_INTERVAL: se citește la fiecare job.
            // Noua perioadă se aplică de la următoarea eliberare, pornind de pe grila existentă.
            next += periodMs * 1_000_000L;

            // Dacă jobul a depășit perioada (ex. publicare lentă), nu se emite o rafală
            // de joburi de recuperare: grila se reînnoiește de la momentul curent.
            long now = System.nanoTime();
            if (now - next > periodMs * 1_000_000L) {
                System.out.println("[periodic] perioadă depășită, resincronizare grilă");
                next = now;
            }
        }
    }

    /** Așteaptă până la momentul absolut targetNanos (nanoTime), rezistent la treziri false. */
    private static void sleepUntil(long targetNanos) throws InterruptedException {
        long remaining;
        while ((remaining = targetNanos - System.nanoTime()) > 0) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            LockSupport.parkNanos(remaining);
        }
    }

    public void setPeriodMs(long periodMs) {
        this.periodMs = periodMs;
    }

    public void setThreshold(double threshold) {
        this.threshold = threshold;
    }

    public long getPeriodMs() {
        return periodMs;
    }

    public double getThreshold() {
        return threshold;
    }
}
