package ssatr.service;

import java.util.concurrent.BlockingQueue;

/**
 * Preia mesajele de un anumit tip ("telemetry", "alarm" sau "status") din coada
 * inbox, le salvează și actualizează dashboard-ul.
 *
 * Formatul mesajelor (câmpuri separate prin ";"):
 *   telemetry:  deviceId;timestamp;temperatura
 *   alarm:      deviceId;timestamp;temperatura;prag
 *   status:     deviceId;timestamp;text
 */
public class MessageProcessor implements Runnable {

    private final String kind;
    private final BlockingQueue<String> inbox;
    private final CsvStorage storage;
    private final Dashboard dashboard;

    public MessageProcessor(String kind, BlockingQueue<String> inbox, CsvStorage storage, Dashboard dashboard) {
        this.kind = kind;
        this.inbox = inbox;
        this.storage = storage;
        this.dashboard = dashboard;
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            String message;
            try {
                message = inbox.take();
            } catch (InterruptedException e) {
                return;
            }

            // un mesaj greșit nu trebuie să oprească thread-ul
            try {
                storage.append(kind, message);
                process(message);
            } catch (RuntimeException e) {
                System.out.println("[" + kind + "] mesaj invalid ignorat: '" + message + "' (" + e + ")");
            }
        }
    }

    private void process(String message) {
        String[] f = message.split(";", -1);
        switch (kind) {
            case "telemetry":   // deviceId;timestamp;temperatura
                requireFields(f, 3);
                dashboard.onTelemetry(f[0], Double.parseDouble(f[2]));
                break;
            case "alarm":       // deviceId;timestamp;temperatura;prag
                requireFields(f, 4);
                Double.parseDouble(f[2]);
                Double.parseDouble(f[3]);
                dashboard.onAlarm(f[0]);
                System.out.println("!!! ALARMĂ " + f[0] + ": temperatura " + f[2] + " > prag " + f[3]);
                break;
            case "status":      // deviceId;timestamp;text
                requireFields(f, 3);
                dashboard.onStatus(f[0], f[2]);
                System.out.println(">>> CONFIRMARE " + f[0] + ": " + f[2]);
                break;
            default:
                throw new IllegalArgumentException("tip necunoscut: " + kind);
        }
    }

    private static void requireFields(String[] fields, int expected) {
        if (fields.length != expected) {
            throw new IllegalArgumentException("se așteptau " + expected + " câmpuri, sunt " + fields.length);
        }
    }
}
