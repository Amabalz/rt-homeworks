package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK SPORADIC: tratează alarmele de temperatură.
 *
 * Evenimentele sosesc în coada alarmEvents (puse de taskul periodic).
 * Intervalul minim între sosiri este MIN_INTERARRIVAL_MS: între două eliberări
 * ale taskului (două alarme publicate) trebuie să treacă cel puțin atât.
 * Intervalul este impus de cod: evenimentele care sosesc mai des sunt
 * respinse, ca să nu fie inundat brokerul.
 */
public class SporadicAlarmTask implements Runnable {

    static final long MIN_INTERARRIVAL_MS = 5000;

    private final String deviceId;
    private final MqttConnection mqtt;
    private final BlockingQueue<Double> alarmEvents;

    private final PeriodicTelemetryTask periodic;

    public SporadicAlarmTask(String deviceId, MqttConnection mqtt, BlockingQueue<Double> alarmEvents,
                             PeriodicTelemetryTask periodic) {
        this.deviceId = deviceId;
        this.mqtt = mqtt;
        this.alarmEvents = alarmEvents;
        this.periodic = periodic;
    }

    @Override
    public void run() {
        // Momentul ultimei eliberări (alarme publicate), pe timp monoton; null = nicio alarmă încă
        Long lastReleaseNanos = null;

        while (!Thread.currentThread().isInterrupted()) {
            double temperature;
            try {
                temperature = alarmEvents.take();   // blochează până sosește un eveniment
            } catch (InterruptedException e) {
                return;
            }

            long arrival = System.nanoTime();
            if (lastReleaseNanos != null
                    && (arrival - lastReleaseNanos) / 1_000_000L < MIN_INTERARRIVAL_MS) {
                long sinceMs = (arrival - lastReleaseNanos) / 1_000_000L;
                System.out.printf(Locale.US, "[sporadic] eveniment RESPINS (T=%.2f): au trecut doar %d ms < %d ms%n",
                        temperature, sinceMs, MIN_INTERARRIVAL_MS);
                continue;
            }

            // eliberare acceptată: jobul publică alarma
            lastReleaseNanos = arrival;
            // Pragul se citește din taskul periodic (valoarea curentă la publicare), nu se
            // transmite prin coadă: coada rămâne simplă (doar temperatura), iar pragul
            // reflectă mereu ultimul SET_THRESHOLD primit.
            double threshold = periodic.getThreshold();
            mqtt.publish(Config.alarmTopic(deviceId), deviceId + ";" + System.currentTimeMillis() + ";"
                    + String.format(Locale.US, "%.2f", temperature) + ";"
                    + String.format(Locale.US, "%.2f", threshold));
            long responseUs = (System.nanoTime() - arrival) / 1000;
            System.out.printf(Locale.US, "[sporadic] ALARMĂ publicată: T=%.2f > prag %.2f (R=%d us)%n",
                    temperature, threshold, responseUs);
        }
    }
}
