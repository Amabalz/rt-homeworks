package ssatr.service;

import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Ultima stare cunoscută a fiecărui device: ultima temperatură, momentul
 * ultimului mesaj, numărul de alarme etc.
 *
 * Este actualizată de thread-urile MessageProcessor și citită de CommandConsole,
 * deci accesul trebuie sincronizat.
 */
public class Dashboard {

    /** Starea unui device. Câmpurile se modifică doar sub lock-ul dashboard-ului. */
    private static class DeviceState {
        double temperature = Double.NaN;
        long lastMessageAt;          // momentul recepției (ceasul serviciului, nu al device-ului)
        int alarms;
        String lastStatus = "-";
    }

    // TreeMap: device-urile apar sortate în tabel
    private final Map<String, DeviceState> devices = new TreeMap<>();

    private DeviceState state(String deviceId) {
        return devices.computeIfAbsent(deviceId, id -> new DeviceState());
    }

    public synchronized void onTelemetry(String deviceId, double temperature) {
        DeviceState d = state(deviceId);
        d.temperature = temperature;
        d.lastMessageAt = System.currentTimeMillis();
    }

    public synchronized void onAlarm(String deviceId) {
        DeviceState d = state(deviceId);
        d.alarms++;
        d.lastMessageAt = System.currentTimeMillis();
    }

    public synchronized void onStatus(String deviceId, String text) {
        DeviceState d = state(deviceId);
        d.lastStatus = text;
        d.lastMessageAt = System.currentTimeMillis();
    }

    /** Afișează un tabel cu starea tuturor device-urilor. */
    public synchronized void print() {
        if (devices.isEmpty()) {
            System.out.println("(niciun device nu a trimis mesaje încă)");
            return;
        }
        long now = System.currentTimeMillis();
        System.out.printf("%-12s %8s  %-16s %7s  %s%n", "DEVICE", "TEMP", "ULTIMUL MESAJ", "ALARME", "ULTIMA CONFIRMARE");
        for (Map.Entry<String, DeviceState> e : devices.entrySet()) {
            DeviceState d = e.getValue();
            String temp = Double.isNaN(d.temperature) ? "-" : String.format(Locale.US, "%.2f", d.temperature);
            System.out.printf("%-12s %8s  %-16s %7d  %s%n",
                    e.getKey(), temp, age(now - d.lastMessageAt), d.alarms, d.lastStatus);
        }
    }

    private static String age(long ms) {
        if (ms < 0) {
            ms = 0;
        }
        return ms < 60_000 ? "acum " + ms / 1000 + " s" : "acum " + ms / 60_000 + " min";
    }
}
