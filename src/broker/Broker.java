package broker;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import protocolos.tcp.ReplyStatus;
import protocolos.tcp.Roles;
import protocolos.tcp.SubControlMessage;
import protocolos.tcp.SubControlStream;
import protocolos.tcp.SubControlType;
import protocolos.tcp.mensagens.HelloMessage;
import protocolos.tcp.mensagens.HelloOkMessage;
import protocolos.tcp.mensagens.RegisterMessage;
import protocolos.tcp.mensagens.ReplyMessage;
import protocolos.tcp.mensagens.SubscribeMessage;
import protocolos.tcp.mensagens.UnsubscribeMessage;
import protocolos.udp.EventCastMessage;
import protocolos.udp.EventCastType;
import protocolos.udp.ReceptorJanela;
import protocolos.udp.mensagens.AckMessage;
import protocolos.udp.mensagens.DataMessage;

public class Broker {

    /* Endereços e portas UDP dos clientes ligados, por id. */
    private final Map<String, InetAddress> subscribersIP = new ConcurrentHashMap<>();
    private final Map<String, Integer> subscribersPorts = new ConcurrentHashMap<>();
    private final Map<String, Integer> publishersPorts = new ConcurrentHashMap<>();

    /* Subscrições de cada subscritor: filtro -> qos. */
    private final Map<String, Map<String, Integer>> subscriberSubscriptions = new ConcurrentHashMap<>();

    /* Estado de receção (hopSeq) de cada publisher, chave ip:porta UDP. */
    private final Map<String, ReceptorJanela> receptoresPublishers = new ConcurrentHashMap<>();

    /* Estado de entrega por subscritor (janela + fila), por id e por ip:porta UDP (para os ACK). */
    private final Map<String, EntregaSubscritor> entregas = new ConcurrentHashMap<>();
    private final Map<String, EntregaSubscritor> entregasPorEndereco = new ConcurrentHashMap<>();
    /* Sessão TCP de cada subscritor, para a poder fechar quando é expulso. */
    private final Map<String, SubControlStream> sessoesSubscritores = new ConcurrentHashMap<>();

    private final String brokerId;
    private final int brokerUDPPort;
    private final int brokerTCPPort;
    private final long evictAfterMs;
    private final InetAddress brokerIP;

    private volatile boolean running;
    private volatile ServerSocket tcpServer;
    private volatile DatagramSocket udpSocket;
    private Thread tcpThread;
    private Thread udpThread;
    private ScheduledExecutorService temporizador;

    private static final long HANDSHAKE_TIMEOUT_MS = 5000;
    private static final long REPLY_TIMEOUT_MS = 5000;
    /** Temporizador de retransmissão por mensagem no salto broker -> subscritor (ms). */
    private static final long RTO_ENTREGA_MS = 200;
    /** Período com que o broker verifica retransmissões (ms). */
    private static final long TICK_MS = 50;

    /** Sem expulsão de subscritores. */
    public Broker(InetAddress brokerIP, String brokerId, int brokerUDPPort, int brokerTCPPort) throws IOException {
        this(brokerIP, brokerId, brokerUDPPort, brokerTCPPort, Long.MAX_VALUE);
    }

    /** evictAfterMs: tempo que um subscritor pode estar sem confirmar nada, havendo algo por lhe entregar. */
    public Broker(InetAddress brokerIP, String brokerId, int brokerUDPPort, int brokerTCPPort,
                  long evictAfterMs) throws IOException {
        if (brokerId == null || brokerId.isBlank()) {
            throw new IllegalArgumentException("id do broker não pode ser vazio");
        }
        validarPorta(brokerUDPPort, "porta UDP");
        validarPorta(brokerTCPPort, "porta TCP");
        this.evictAfterMs = evictAfterMs;
        this.brokerId = brokerId;
        this.brokerUDPPort = brokerUDPPort;
        this.brokerTCPPort = brokerTCPPort;
        this.brokerIP = brokerIP == null ? InetAddress.getLoopbackAddress() : brokerIP;
    }

    public synchronized void start() throws IOException {
        if (running) return;

        tcpServer = new ServerSocket(brokerTCPPort, 50, brokerIP);
        udpSocket = new DatagramSocket(brokerUDPPort, brokerIP);
        running = true;

        tcpThread = new Thread(this::aceitarLigacoesTCP, "broker-tcp-" + brokerId);
        tcpThread.setDaemon(true);
        tcpThread.start();

        udpThread = new Thread(this::receberDatagramasUDP, "broker-udp-" + brokerId);
        udpThread.setDaemon(true);
        udpThread.start();

        temporizador = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "broker-timer-" + brokerId);
            t.setDaemon(true);
            return t;
        });
        temporizador.scheduleWithFixedDelay(this::tratarTemporizadores,
                TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
    }

    public void run() throws IOException {
        start();
        try {
            while (running) Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stop();
        }
    }

    public synchronized void stop() {
        running = false;
        if (tcpServer != null && !tcpServer.isClosed()) {
            try { tcpServer.close(); } catch (IOException ignored) { }
        }
        if (udpSocket != null && !udpSocket.isClosed()) udpSocket.close();
        if (temporizador != null) temporizador.shutdownNow();
    }

    // ------------------------------------------------------------------ TCP

    private void aceitarLigacoesTCP() {
        while (running) {
            try {
                Socket socket = tcpServer.accept();
                Thread session = new Thread(() -> tratarSessaoTCP(socket),
                        "broker-tcp-session-" + socket.getInetAddress().getHostAddress());
                session.setDaemon(true);
                session.start();
            } catch (IOException e) {
                if (running) System.err.println("Erro a aceitar ligação TCP: " + e.getMessage());
            }
        }
    }

    private void tratarSessaoTCP(Socket socket) {
        String id = null;
        Roles role = null;
        try {
            SubControlStream stream = new SubControlStream(socket,
                    HANDSHAKE_TIMEOUT_MS, REPLY_TIMEOUT_MS);

            SubControlMessage first = stream.receber();
            if (first == null || first.getSubControlType() != SubControlType.HELLO) {
                stream.fechar();
                return;
            }

            HelloMessage hello = (HelloMessage) first;
            id = hello.getId();
            role = hello.getRole();

            if (role == Roles.PUBLISHER) {
                publishersPorts.put(id, hello.getUdpPort());
            } else if (role == Roles.SUBSCRIBER) {
                subscribersIP.put(id, socket.getInetAddress());
                subscribersPorts.put(id, hello.getUdpPort());
                subscriberSubscriptions.putIfAbsent(id, new ConcurrentHashMap<>());
                entregaDe(id, socket.getInetAddress(), hello.getUdpPort());
                sessoesSubscritores.put(id, stream);
            }

            stream.enviar(new HelloOkMessage(brokerUDPPort));

            SubControlMessage message;
            while ((message = stream.receber()) != null) {
                SubControlType type = message.getSubControlType();
                if (type == SubControlType.REGISTER && role == Roles.PUBLISHER) {
                    boolean ok = true;
                    for (RegisterMessage.Fluxo fluxo : ((RegisterMessage) message).getFluxos()) {
                        if (!topicoValido(fluxo.getTopico())) ok = false;
                    }
                    stream.enviar(new ReplyMessage(SubControlType.REGISTER,
                            ok ? ReplyStatus.OK : ReplyStatus.BAD_FILTER));

                } else if (type == SubControlType.SUBSCRIBE && role == Roles.SUBSCRIBER) {
                    SubscribeMessage subscribe = (SubscribeMessage) message;
                    if (filtroValido(subscribe.getFiltro())) {
                        subscribe(id, subscribe.getFiltro(), subscribe.getQos());
                        stream.enviar(new ReplyMessage(SubControlType.SUBSCRIBE, ReplyStatus.OK));
                    } else {
                        stream.enviar(new ReplyMessage(SubControlType.SUBSCRIBE, ReplyStatus.BAD_FILTER));
                    }

                } else if (type == SubControlType.UNSUBSCRIBE && role == Roles.SUBSCRIBER) {
                    String filtro = ((UnsubscribeMessage) message).getFiltro();
                    unsubscribe(id, filtro);
                    stream.enviar(new ReplyMessage(SubControlType.UNSUBSCRIBE, ReplyStatus.OK));

                } else if (type == SubControlType.BYE) {
                    stream.enviar(new ReplyMessage(SubControlType.BYE, ReplyStatus.OK));
                    stream.fechar();
                    break;

                } else {
                    stream.enviar(new ReplyMessage(type, ReplyStatus.BAD_REQUEST));
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            // A stream já trata o fecho e os motivos da sessão.
        } finally {
            if (id != null) {
                if (role == Roles.PUBLISHER) {
                    Integer porta = publishersPorts.remove(id);
                    if (porta != null) {
                        receptoresPublishers.remove(socket.getInetAddress().getHostAddress() + ":" + porta);
                    }
                } else if (role == Roles.SUBSCRIBER) {
                    removerEntrega(id);
                    sessoesSubscritores.remove(id);
                    subscribersIP.remove(id);
                    subscribersPorts.remove(id);
                    subscriberSubscriptions.remove(id);
                }
            }
        }
    }

    // ------------------------------------------------------------------ UDP

    private void receberDatagramasUDP() {
        byte[] buffer = new byte[EventCastMessage.TAMANHO_BUFFER];
        while (running) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                udpSocket.receive(packet);
                try {
                    EventCastMessage message = EventCastMessage.deserialize(
                            packet.getData(), packet.getLength());

                    if (message instanceof DataMessage) {
                        tratarDataUDP((DataMessage) message, packet.getAddress(), packet.getPort());
                    } else if (message instanceof AckMessage) {
                        tratarAckUDP((AckMessage) message, packet.getAddress(), packet.getPort());
                    }
                } catch (IllegalArgumentException ignored) {
                    // Datagramas inválidos são descartados sem alterar o estado.
                }
            } catch (IOException e) {
                if (running) System.err.println("Erro a receber datagrama UDP: " + e.getMessage());
            }
        }
    }

    private void tratarDataUDP(DataMessage message, InetAddress senderIP, int senderPort) {
        if (message.getEventCastType() != EventCastType.PUBLISH) {
            return;
        }

        String publisherKey = senderIP.getHostAddress() + ":" + senderPort;
        ReceptorJanela receptor = receptoresPublishers
                .computeIfAbsent(publisherKey, k -> new ReceptorJanela());

        /* Só a primeira chegada de cada hopSeq é publicada; retransmissões só são confirmadas. */
        if (receptor.receber(message.getHopSeq())) publish(message);

        /* ACK cumulativo + SACK do estado atual, para novos e para duplicados. */
        enviarUDP(receptor.criarAck(), senderIP, senderPort);
    }

    private void tratarAckUDP(AckMessage ack, InetAddress senderIP, int senderPort) {
        EntregaSubscritor entrega =
                entregasPorEndereco.get(senderIP.getHostAddress() + ":" + senderPort);
        if (entrega != null) entrega.aoReceberAck(ack, System.currentTimeMillis());
    }

    private void tratarTemporizadores() {
        try {
            long agora = System.currentTimeMillis();
            for (Map.Entry<String, EntregaSubscritor> e : entregas.entrySet()) {
                if (e.getValue().expirou(agora, evictAfterMs)) {
                    expulsar(e.getKey());
                } else {
                    e.getValue().tick(agora);
                }
            }
        } catch (RuntimeException e) {
            System.err.println("Erro no temporizador do broker: " + e);
        }
    }

    /** Expulsa um subscritor que deixou de confirmar: descarta a fila e fecha-lhe a sessão TCP. */
    private void expulsar(String id) {
        System.err.println("Broker " + brokerId + ": subscritor '" + id
                + "' expulso (sem confirmar há mais de evict_after)");
        removerEntrega(id);
        SubControlStream sessao = sessoesSubscritores.remove(id);
        if (sessao != null) sessao.fechar();
    }

    /** Estado de entrega do subscritor, criado na primeira vez que é preciso. */
    private EntregaSubscritor entregaDe(String id, InetAddress ip, int port) {
        return entregas.computeIfAbsent(id, k -> {
            EntregaSubscritor entrega =
                    new EntregaSubscritor(m -> enviarUDP(m, ip, port), RTO_ENTREGA_MS);
            entregasPorEndereco.put(ip.getHostAddress() + ":" + port, entrega);
            return entrega;
        });
    }

    private void removerEntrega(String id) {
        EntregaSubscritor entrega = entregas.remove(id);
        if (entrega != null) entregasPorEndereco.values().remove(entrega);
    }

    private void enviarUDP(EventCastMessage message, InetAddress ip, int port) {
        if (!running || udpSocket == null) return;
        try {
            byte[] data = message.serialize();
            DatagramPacket packet = new DatagramPacket(data, data.length, ip, port);
            udpSocket.send(packet);
        } catch (IOException e) {
            System.err.println("Erro a enviar datagrama UDP: " + e.getMessage());
        }
    }

    // ------------------------------------------------- subscrições e publicação

    public void subscribe(String subscriberId, String filter, int qos) {
        validarId(subscriberId);
        if (!filtroValido(filter)) throw new IllegalArgumentException("filtro inválido: " + filter);
        if (qos != 1 && qos != 2) throw new IllegalArgumentException("qos inválido: " + qos);
        subscriberSubscriptions.computeIfAbsent(subscriberId, k -> new ConcurrentHashMap<>())
                .put(filter, qos);
        // Sem retenção: a subscrição só recebe o que for publicado a partir daqui.
    }

    public void unsubscribe(String subscriberId, String filter) {
        validarId(subscriberId);
        Map<String, Integer> subscriptions = subscriberSubscriptions.get(subscriberId);
        if (subscriptions == null) return;
        subscriptions.remove(filter);

        // O que já estava em fila e deixou de ter filtro não deve ser enviado.
        EntregaSubscritor entrega = entregas.get(subscriberId);
        if (entrega != null) entrega.purgar(t -> qosMaximo(subscriptions, t) != -1);
    }

    /** Publica uma mensagem e entrega uma só cópia a cada subscritor com algum filtro correspondente. */
    public void publish(DataMessage message) {
        if (message == null) throw new IllegalArgumentException("mensagem não pode ser nula");
        if (message.getEventCastType() != EventCastType.PUBLISH) {
            throw new IllegalArgumentException("a mensagem publicada deve ser PUBLISH");
        }

        for (Map.Entry<String, Map<String, Integer>> entry : subscriberSubscriptions.entrySet()) {
            int maxQosFiltros = qosMaximo(entry.getValue(), message.getTopico());
            if (maxQosFiltros != -1) {
                entregar(message, entry.getKey(), maxQosFiltros);
            }
        }
    }

    /** Maior qos entre os filtros que correspondem ao tópico, ou -1 se nenhum corresponde. */
    private static int qosMaximo(Map<String, Integer> subscricoes, String topico) {
        int max = -1;
        for (Map.Entry<String, Integer> s : subscricoes.entrySet()) {
            if (corresponde(topico, s.getKey())) max = Math.max(max, s.getValue());
        }
        return max;
    }

    private void entregar(DataMessage message, String subscriberId, int maxQosFiltros) {
        EntregaSubscritor entrega = entregas.get(subscriberId);
        if (entrega == null) return;

        int qosEfetivo = Math.min(message.getQos(), maxQosFiltros);
        entrega.entregar(message, qosEfetivo, System.currentTimeMillis());
    }

    // ------------------------------------------------------------------ getters

    public String getBrokerId() { return brokerId; }

    public int getBrokerUDPPort() { return brokerUDPPort; }

    public int getBrokerTCPPort() { return brokerTCPPort; }

    public InetAddress getBrokerIP() { return brokerIP; }

    public boolean isRunning() { return running; }

    public Map<String, InetAddress> getSubscribersIP() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(subscribersIP));
    }

    public Map<String, Integer> getSubscribersPorts() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(subscribersPorts));
    }

    public Map<String, Integer> getPublishersPorts() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(publishersPorts));
    }

    public Map<String, Integer> getSubscriptions(String subscriberId) {
        Map<String, Integer> subscriptions = subscriberSubscriptions.get(subscriberId);
        return subscriptions == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(subscriptions));
    }

    // ------------------------------------------------------------------ validação

    private static void validarId(String id) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("id não pode ser vazio");
        if (id.getBytes(StandardCharsets.UTF_8).length > 255)
            throw new IllegalArgumentException("id excede 255 bytes");
    }

    private static void validarPorta(int porta, String nome) {
        if (porta < 1 || porta > 65535) {
            throw new IllegalArgumentException(nome + " fora do intervalo 1..65535");
        }
    }

    /** Tópico: exatamente três níveis não vazios (regiao/estacao/metrica), sem '*'. */
    static boolean topicoValido(String topico) {
        if (topico == null || topico.getBytes(StandardCharsets.UTF_8).length > 255) return false;
        return niveisValidos(topico.split("/", -1), 3, 3);
    }

    /** Filtro: um tópico completo, ou um prefixo de 1 ou 2 níveis terminado em "/*". */
    static boolean filtroValido(String filtro) {
        if (filtro == null || filtro.getBytes(StandardCharsets.UTF_8).length > 255) return false;
        if (filtro.endsWith("/*")) {
            String prefixo = filtro.substring(0, filtro.length() - 2);
            return niveisValidos(prefixo.split("/", -1), 1, 2);
        }
        return topicoValido(filtro);
    }

    private static boolean niveisValidos(String[] niveis, int min, int max) {
        if (niveis.length < min || niveis.length > max) return false;
        for (String n : niveis) {
            if (n.isEmpty() || n.contains("*")) return false;
        }
        return true;
    }

    /** Igualdade com o tópico, ou prefixo quando o filtro termina em "/*". */
    static boolean corresponde(String topico, String filtro) {
        if (filtro.endsWith("/*")) {
            return topico.startsWith(filtro.substring(0, filtro.length() - 1));
        }
        return filtro.equals(topico);
    }
}