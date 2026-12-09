package broker;
 
import java.net.InetAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
 
import protocolos.tcp.SubControlStream;
 
/**
 * Um broker vizinho com sessão SubControl estabelecida (fase 4).
 *
 * - entrega : envio EventCast para o vizinho (janela, fila e temporizadores próprios),
 *             igual ao de um subscritor mas com mensagens PUBLISH e o qos original.
 * - rotas   : filtros que o vizinho nos anunciou — "há interesse nesta direção".
 *             É a tabela de encaminhamento: consultada por cada publicação que chega.
 * - anunciado : filtros que já lhe anunciámos, para lhe enviar só as diferenças.
 */
final class Vizinho {
 
    final String id;
    final InetAddress ip;
    final int dataPort;
    final SubControlStream sessao;
    final EntregaSubscritor entrega;
 
    /** filtro -> qos, aprendido com o vizinho (SUBSCRIBE/UNSUBSCRIBE na sessão entre brokers). */
    final Map<String, Integer> rotas = new ConcurrentHashMap<>();
 
    /** Publicações reencaminhadas para este vizinho (para comparar flooding e propagação). */
    final AtomicLong reencaminhadas = new AtomicLong();
 
    /** filtro -> qos, o que lhe anunciámos. Protegido pelo trinco das rotas do Broker. */
    final Map<String, Integer> anunciado = new HashMap<>();
 
    Vizinho(String id, InetAddress ip, int dataPort, SubControlStream sessao, EntregaSubscritor entrega) {
        this.id = id;
        this.ip = ip;
        this.dataPort = dataPort;
        this.sessao = sessao;
        this.entrega = entrega;
    }
 
    /** Chave ip:porta UDP, a mesma usada para identificar a origem dos datagramas. */
    String chave() {
        return ip.getHostAddress() + ":" + dataPort;
    }
}
 