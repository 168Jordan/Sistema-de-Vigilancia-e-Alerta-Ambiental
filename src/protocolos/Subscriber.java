package protocolos;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import config.Config;
import protocolos.tcp.Ligacao;
import protocolos.tcp.Roles;
import protocolos.tcp.SubControlMessage;
import protocolos.tcp.SubControlStream;
import protocolos.tcp.mensagens.HelloMessage;
import protocolos.tcp.mensagens.HelloOkMessage;
import protocolos.tcp.mensagens.ReplyMessage;
import protocolos.tcp.mensagens.SubscribeMessage;
import protocolos.tcp.mensagens.UnsubscribeMessage;
import protocolos.udp.EventCastMessage;
import protocolos.udp.EventCastType;
import protocolos.udp.ReceptorJanela;
import protocolos.udp.mensagens.DataMessage;

public final class Subscriber {

    private static final long TEMPO_LIGACAO_MS = 10_000;

    private Subscriber() { }

    public static void run(String id, Config config) throws Exception {
        long inicio = System.currentTimeMillis();       // "at" conta a partir daqui
        Config.Endereco broker = config.getEndereco("broker_control");
        String logPath = config.getString("log");
        long fim = inicio + config.getInt("duration") * 1000L;
        List<Config.Subscribe> subscricoes = config.subscribes();
        List<Config.At> acoes = new ArrayList<>(config.ats());
        acoes.sort(Comparator.comparingInt(Config.At::segundos));   // sort estável

        Socket tcpSocket = Ligacao.ligar(broker.host(), broker.porta(), TEMPO_LIGACAO_MS);
        SubControlStream stream = new SubControlStream(tcpSocket, 5000, 5000);
        DatagramSocket udpSocket = new DatagramSocket();

        try (BufferedWriter logWriter = new BufferedWriter(new FileWriter(logPath, false))) {
            stream.enviar(new HelloMessage(Roles.SUBSCRIBER, udpSocket.getLocalPort(), id));
            SubControlMessage resp = stream.receber();
            if (!(resp instanceof HelloOkMessage)) {
                throw new IOException("handshake falhou: esperado HELLO_OK");
            }

            for (Config.Subscribe s : subscricoes) {
                pedir(stream, new SubscribeMessage(s.qos(), s.filtro()), "subscribe " + s.filtro());
            }

            // O ciclo UDP corre à parte; o fio principal trata das ações temporizadas (TCP).
            AtomicBoolean ativo = new AtomicBoolean(true);
            Thread recetor = new Thread(
                    () -> receberEntregas(id, udpSocket, logWriter, ativo), "subscriber-udp-" + id);
            recetor.start();
            try {
                executarAcoes(stream, acoes, inicio);
                dormirAte(fim);
            } finally {
                ativo.set(false);
                recetor.join();     // o log só fecha depois de o recetor parar
            }
            stream.encerrar();
        } finally {
            udpSocket.close();
            stream.fechar();
        }
    }

    private static void executarAcoes(SubControlStream stream, List<Config.At> acoes, long inicio)
            throws InterruptedException {
        for (Config.At a : acoes) {
            dormirAte(inicio + a.segundos() * 1000L);
            if (stream.estaFechada()) return;           // expulso: já não há sessão
            try {
                if (a.subscribe()) {
                    pedir(stream, new SubscribeMessage(a.qos(), a.filtro()), "subscribe " + a.filtro());
                } else {
                    pedir(stream, new UnsubscribeMessage(a.filtro()), "unsubscribe " + a.filtro());
                }
            } catch (IOException e) {
                System.err.println("Aviso: sessão perdida: " + e.getMessage());
                return;
            }
        }
    }

    private static void pedir(SubControlStream stream, SubControlMessage m, String descricao)
            throws IOException {
        stream.enviar(m);
        SubControlMessage r = stream.receber();
        if (!(r instanceof ReplyMessage) || !((ReplyMessage) r).isOk()) {
            System.err.println("Aviso: pedido rejeitado: " + descricao);
        }
    }

    private static void dormirAte(long instante) throws InterruptedException {
        long espera = instante - System.currentTimeMillis();
        if (espera > 0) Thread.sleep(espera);
    }

    private static void receberEntregas(String id, DatagramSocket udpSocket,
                                        BufferedWriter logWriter, AtomicBoolean ativo) {
        byte[] buf = new byte[EventCastMessage.TAMANHO_BUFFER];
        ReceptorJanela receptor = new ReceptorJanela();
        Set<String> entreguesQos2 = new HashSet<>();
        try {
            udpSocket.setSoTimeout(200);
            while (ativo.get()) {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                try {
                    udpSocket.receive(packet);
                } catch (SocketTimeoutException e) {
                    continue;
                }

                EventCastMessage msg;
                try {
                    msg = EventCastMessage.deserialize(packet.getData(), packet.getLength());
                } catch (IllegalArgumentException e) {
                    continue;   // datagrama inválido: descartado, sem ACK
                }

                if (msg instanceof DataMessage && msg.getEventCastType() == EventCastType.DELIVER) {
                    DataMessage entrega = (DataMessage) msg;
                    receptor.receber(entrega.getHopSeq());

                    boolean escrever;
                    if (entrega.getQos() == 1) {
                        escrever = true;                      // G1: regista todas as chegadas
                    } else {                                  // G2: unicidade por (tópico, msgId)
                        escrever = entreguesQos2.add(entrega.getTopico() + "\u0000" + entrega.getMsgId());
                    }
                    if (escrever) {
                        logWriter.write(System.currentTimeMillis() + " " + id + " "
                                + entrega.getTopico() + " " + entrega.getMsgId());
                        logWriter.newLine();
                        logWriter.flush();
                    }

                    // ACK do estado atual, também para repetidas
                    byte[] ack = receptor.criarAck().serialize();
                    udpSocket.send(new DatagramPacket(ack, ack.length,
                            packet.getAddress(), packet.getPort()));
                }
            }
        } catch (SocketException e) {
            // socket fechado: fim normal
        } catch (IOException e) {
            System.err.println("Erro no recetor UDP: " + e.getMessage());
        }
    }
}