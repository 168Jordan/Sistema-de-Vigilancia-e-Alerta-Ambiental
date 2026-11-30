package protocolos.tcp;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

public final class Ligacao {

    private Ligacao() { }

    /** Tenta ligar a cada 200 ms até maxMs: os papéis arrancam todos ao mesmo tempo. */
    public static Socket ligar(String host, int porta, long maxMs) throws IOException {
        long limite = System.currentTimeMillis() + maxMs;
        while (true) {
            Socket s = new Socket();
            try {
                s.connect(new InetSocketAddress(host, porta), 2000);
                return s;
            } catch (IOException e) {
                try { s.close(); } catch (IOException ignored) { }
                if (System.currentTimeMillis() >= limite) throw e;
                try {
                    Thread.sleep(200);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrompido a ligar ao broker", ie);
                }
            }
        }
    }
}