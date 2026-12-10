package protocolos;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import config.Config;
import protocolos.tcp.Roles;
import protocolos.tcp.SubControlMessage;
import protocolos.tcp.SubControlStream;
import protocolos.tcp.mensagens.HelloMessage;
import protocolos.tcp.mensagens.HelloOkMessage;
import protocolos.tcp.mensagens.RegisterMessage;
import protocolos.tcp.mensagens.ReplyMessage;
import protocolos.udp.EmissorJanela;
import protocolos.udp.EventCastMessage;
import protocolos.udp.EventCastType;
import protocolos.udp.mensagens.AckMessage;
import protocolos.tcp.Ligacao;

public final class Publisher {

    /** Temporizador de retransmissão por mensagem (ms). */
    static final long RTO_MS = 200;

    private Publisher() { }

    /** Publicação já feita (e registada) à espera de espaço na janela de envio. */
    private static final class PorEnviar {
        final int qos;
        final long msgId;
        final String topico;
        final byte[] conteudo;

        PorEnviar(int qos, long msgId, String topico, byte[] conteudo) {
            this.qos = qos;
            this.msgId = msgId;
            this.topico = topico;
            this.conteudo = conteudo;
        }
    }

    public static void run(String id, Config config) throws Exception {
        Config.Endereco broker = config.getEndereco("broker_control");
        String logPath = config.getString("log");
        int startAfter = config.getInt("start_after");
        long drainMs = config.getInt("drain") * 1000L;
        List<Config.Publish> fluxos = config.publishes();

        Socket tcpSocket = Ligacao.ligar(broker.host(), broker.porta(), 10_000);
        SubControlStream stream = new SubControlStream(tcpSocket, 5000, 5000);
        DatagramSocket udpSocket = new DatagramSocket();

        try (BufferedWriter logWriter = new BufferedWriter(new FileWriter(logPath, false))) {
            stream.enviar(new HelloMessage(Roles.PUBLISHER, udpSocket.getLocalPort(), id));

            SubControlMessage resp = stream.receber();
            if (!(resp instanceof HelloOkMessage)) {
                throw new IOException("handshake falhou: esperado HELLO_OK");
            }
            // Regista cada fluxo no broker (um REGISTER por fluxo, cada um com o seu REPLY).
            for (Config.Publish f : fluxos) {
                stream.enviar(new RegisterMessage(List.of(new RegisterMessage.Fluxo(f.qos(), f.topico()))));
                SubControlMessage reply = stream.receber();
                if (!(reply instanceof ReplyMessage) || !((ReplyMessage) reply).isOk()) {
                    throw new IOException("REGISTER recusado para " + f.topico());
                }
            }

            final int brokerDataPort = ((HelloOkMessage) resp).getUdpPort();
            final InetAddress brokerAddr = InetAddress.getByName(broker.host());

            EmissorJanela emissor = new EmissorJanela(m -> {
                byte[] bytes = m.serialize();
                udpSocket.send(new DatagramPacket(bytes, bytes.length, brokerAddr, brokerDataPort));
            }, RTO_MS);

            Thread.sleep(startAfter * 1000L);

            int fluxo = 0;          // fluxo corrente
            int noFluxo = 0;        // publicações já feitas nesse fluxo
            long msgId = 1;
            long proximoEnvio = System.currentTimeMillis();
            long fimDrain = Long.MAX_VALUE;
            /*
             * A publicação (publish()) acontece ao ritmo da configuração e é registada nesse
             * momento; o envio espera por espaço na janela. Assim o drain conta a partir da
             * última publicação, mesmo que o broker deixe de confirmar e a janela fique cheia
             * (sem isto, o publicador nunca terminava).
             */
            Deque<PorEnviar> fila = new ArrayDeque<>();
            byte[] buf = new byte[EventCastMessage.TAMANHO_BUFFER];

            fluxo = saltarVazios(fluxos, fluxo);

            while (true) {
                long agora = System.currentTimeMillis();
                boolean haPorEnviar = fluxo < fluxos.size();

                // 1. publica a próxima mensagem se for a hora (regista-a e põe-na na fila)
                if (haPorEnviar && agora >= proximoEnvio) {
                    Config.Publish f = fluxos.get(fluxo);
                    byte[] conteudo = ("Sensor data " + (noFluxo + 1)).getBytes(StandardCharsets.UTF_8);
                    fila.add(new PorEnviar(f.qos(), msgId, f.topico(), conteudo));

                    logWriter.write(agora + " " + id + " " + f.topico() + " " + msgId);
                    logWriter.newLine();
                    logWriter.flush();

                    msgId++;
                    noFluxo++;
                    proximoEnvio = agora + 1000 / Math.max(1, f.rate());
                    if (noFluxo >= f.count()) {
                        fluxo = saltarVazios(fluxos, fluxo + 1);
                        noFluxo = 0;
                        if (fluxo >= fluxos.size()) fimDrain = agora + drainMs;
                    }
                }

                // 2. envia o que estiver na fila e couber na janela
                while (!fila.isEmpty() && emissor.temEspaco()) {
                    PorEnviar e = fila.poll();
                    emissor.enviar(EventCastType.PUBLISH, e.qos, e.msgId, e.topico, e.conteudo, agora);
                }

                // 3. retransmite o que expirou
                emissor.retransmitirExpirados(agora);

                // 4. terminação: tudo enviado e confirmado, ou esgotou o drain
                haPorEnviar = fluxo < fluxos.size();
                if (!haPorEnviar && fila.isEmpty() && emissor.tudoConfirmado()) break;
                if (agora >= fimDrain) {
                    System.err.println("Aviso: " + (emissor.emVoo() + fila.size())
                            + " publicações sem confirmação ao fim de drain");
                    break;
                }

                // 5. espera por um ACK até ao próximo evento (publicação, expiração ou fim do drain)
                long prazo = Math.min(emissor.proximoPrazo(), fimDrain);
                if (haPorEnviar) prazo = Math.min(prazo, proximoEnvio);
                long espera = Math.max(1, Math.min(1000, prazo - System.currentTimeMillis()));
                udpSocket.setSoTimeout((int) espera);

                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                try {
                    udpSocket.receive(packet);
                } catch (SocketTimeoutException e) {
                    continue;
                }
                try {
                    EventCastMessage msg = EventCastMessage.deserialize(
                            packet.getData(), packet.getLength());
                    if (msg instanceof AckMessage) emissor.aoReceberAck((AckMessage) msg);
                } catch (IllegalArgumentException ignored) {
                    // datagrama inválido: descartado
                }
            }
            System.err.println(id + ": publicadas=" + (msgId - 1)
                    + " retransmissões=" + emissor.getRetransmissoes());
        } finally {
            udpSocket.close();
            stream.encerrar();
            stream.fechar();
        }
    }

    private static int saltarVazios(List<Config.Publish> fluxos, int i) {
        while (i < fluxos.size() && fluxos.get(i).count() == 0) i++;
        return i;
    }
}