import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class ServidorMaestro {
    private static final int PUERTO = 4000;
    private static final List<ServidorDisponible> esclavos = new ArrayList<>();
    private static final List<DataOutputStream> conexionesEsclavos = new ArrayList<>();
    private static final AtomicInteger indice = new AtomicInteger(0);
    private static volatile boolean estoyActivo = true;

    public static void main(String[] args) {
        try (ServerSocket servidor = new ServerSocket(PUERTO)) {
            System.out.println("Servidor maestro iniciado en el puerto " + PUERTO);

            iniciarHeartbeat();

            while (true) {
                Socket socket = servidor.accept();
                new ManejadorConexion(socket).start();
            }
        } catch (IOException e) {
            System.err.println("Error en el maestro: " + e.getMessage());
        }
    }

    private static void iniciarHeartbeat() {
        Thread heartbeatThread = new Thread(() -> {
            while (estoyActivo) {
                try {
                    Thread.sleep(5000);
                    synchronized (conexionesEsclavos) {
                        for (DataOutputStream dos : new ArrayList<>(conexionesEsclavos)) {
                            try {
                                dos.writeUTF("HEARTBEAT");
                                dos.flush();
                            } catch (IOException e) {
                                conexionesEsclavos.remove(dos);
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        heartbeatThread.setDaemon(true);
        heartbeatThread.start();
    }

    private static synchronized void registrarEsclavo(ServidorDisponible esclavo, DataOutputStream dos) {
        for (int i = 0; i < esclavos.size(); i++) {
            ServidorDisponible actual = esclavos.get(i);
            if (actual.mismoServidor(esclavo)) {
                esclavos.set(i, esclavo);
                return;
            }
        }
        esclavos.add(esclavo);
        synchronized (conexionesEsclavos) {
            conexionesEsclavos.add(dos);
        }
    }

    private static synchronized void quitarEsclavo(ServidorDisponible esclavo) {
        esclavos.removeIf(actual -> actual.mismoServidor(esclavo));
    }

    private static synchronized ServidorDisponible elegirEsclavo() {
        if (esclavos.isEmpty()) {
            return null;
        }
        int posicion = Math.floorMod(indice.getAndIncrement(), esclavos.size());
        return esclavos.get(posicion);
    }

    static class ManejadorConexion extends Thread {
        private final Socket socket;

        ManejadorConexion(Socket socket) {
            this.socket = socket;
        }

        public void run() {
            try (DataInputStream dis = new DataInputStream(socket.getInputStream());
                 DataOutputStream dos = new DataOutputStream(socket.getOutputStream())) {

                String tipo = dis.readUTF();

                if ("REGISTER".equals(tipo)) {
                    String host = dis.readUTF();
                    int puerto = dis.readInt();
                    ServidorDisponible esclavo = new ServidorDisponible(host, puerto);
                    registrarEsclavo(esclavo, dos);
                    System.out.println("Esclavo registrado: " + host + ":" + puerto);

                    dos.writeUTF("OK");
                    dos.flush();

                    try {
                        while (true) {
                            String mensaje = dis.readUTF();
                            if ("UNREGISTER".equals(mensaje)) {
                                quitarEsclavo(esclavo);
                                System.out.println("Esclavo dado de baja: " + host + ":" + puerto);
                                break;
                            }
                        }
                    } catch (EOFException e) {
                        quitarEsclavo(esclavo);
                    }
                } else if ("CLIENT".equals(tipo)) {
                    ServidorDisponible esclavo = elegirEsclavo();
                    if (esclavo == null) {
                        dos.writeUTF("NO_SLAVE");
                        dos.flush();
                        return;
                    }

                    dos.writeUTF("SLAVE");
                    dos.writeUTF(esclavo.host);
                    dos.writeInt(esclavo.puerto);
                    dos.writeInt(0);  // Indicar que no hay servidores alternos
                    dos.flush();
                    System.out.println("Cliente redirigido a " + esclavo.host + ":" + esclavo.puerto);
                } else {
                    dos.writeUTF("ERROR");
                    dos.writeUTF("Tipo de conexión no soportado");
                    dos.flush();
                }
            } catch (IOException e) {
                System.out.println("Error gestionando conexión del maestro: " + e.getMessage());
            } finally {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    static class ServidorDisponible {
        private final String host;
        private final int puerto;

        ServidorDisponible(String host, int puerto) {
            this.host = host;
            this.puerto = puerto;
        }

        boolean mismoServidor(ServidorDisponible otro) {
            return host.equals(otro.host) && puerto == otro.puerto;
        }
    }
}