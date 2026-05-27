import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class ServidorChat {
    private static final int PUERTO_CHAT = 5001;
    private static final int PUERTO_MAESTRO = 4000;
    private static final String HOST_MAESTRO = "localhost";
    private static final long TIMEOUT_HEARTBEAT = 12000;
    private static final int PUERTO_MAESTRO_LOCAL = 4001;
    
    private static Set<DataOutputStream> clientes = new HashSet<>();
    private static AtomicBoolean soySlave = new AtomicBoolean(true);
    private static long ultimoHeartbeat = System.currentTimeMillis();
    private static ServerSocket socketMaestro = null;

    public static void main(String[] args) {
        int puertoChat = args.length > 0 ? Integer.parseInt(args[0]) : PUERTO_CHAT;
        String hostAnuncio = args.length > 1 ? args[1] : resolverHostLocal();
        int puertoMaestro = args.length > 2 ? Integer.parseInt(args[2]) : PUERTO_MAESTRO;
        String hostMaestro = args.length > 3 ? args[3] : HOST_MAESTRO;

        registrarEnMaestro(hostMaestro, puertoMaestro, hostAnuncio, puertoChat);

        try (ServerSocket servidor = new ServerSocket(puertoChat)) {
            System.out.println("Servidor esclavo iniciado en el puerto " + puertoChat);
            System.out.println("Registrado en el maestro " + hostMaestro + ":" + puertoMaestro);

            while (true) {
                Socket socket = servidor.accept();
                System.out.println("Nueva conexión desde: " + socket.getInetAddress().getHostAddress());
                new ManejadorCliente(socket).start();
            }
        } catch (IOException e) {
            System.err.println("Error en el servidor esclavo: " + e.getMessage());
        }
    }

    private static void registrarEnMaestro(String hostMaestro, int puertoMaestro, String hostAnuncio, int puertoChat) {
        Thread registroThread = new Thread(() -> {
            while (soySlave.get()) {
                try {
                    Socket socketRegistro = new Socket(hostMaestro, puertoMaestro);
                    DataInputStream dis = new DataInputStream(socketRegistro.getInputStream());
                    DataOutputStream dos = new DataOutputStream(socketRegistro.getOutputStream());

                    dos.writeUTF("REGISTER");
                    dos.writeUTF(hostAnuncio);
                    dos.writeInt(puertoChat);
                    dos.flush();

                    String confirmacion = dis.readUTF();
                    if ("OK".equals(confirmacion)) {
                        System.out.println("Registrado en maestro: " + hostMaestro + ":" + puertoMaestro);
                        
                        while (soySlave.get()) {
                            try {
                                String mensaje = dis.readUTF();
                                if ("HEARTBEAT".equals(mensaje)) {
                                    ultimoHeartbeat = System.currentTimeMillis();
                                }
                            } catch (EOFException e) {
                                break;
                            }
                        }
                    }
                    socketRegistro.close();
                } catch (IOException e) {
                    if (soySlave.get()) {
                        long sinHeartbeat = System.currentTimeMillis() - ultimoHeartbeat;
                        if (sinHeartbeat > TIMEOUT_HEARTBEAT) {
                            System.out.println("Maestro no disponible por " + sinHeartbeat + "ms. Promoviendo a maestro...");
                            soySlave.set(false);
                            iniciarComoMaestro();
                            return;
                        }
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException ignored) {
                        }
                    }
                }
            }
        });
        registroThread.setDaemon(false);
        registroThread.start();
    }

    private static void iniciarComoMaestro() {
        try {
            socketMaestro = new ServerSocket(PUERTO_MAESTRO_LOCAL);
            System.out.println("Este servidor ahora actúa como maestro en puerto " + PUERTO_MAESTRO_LOCAL);
            
            while (!soySlave.get()) {
                Socket socket = socketMaestro.accept();
                new ManejadorMaestro(socket).start();
            }
        } catch (IOException e) {
            System.err.println("Error iniciando modo maestro: " + e.getMessage());
        }
    }

    static class ManejadorMaestro extends Thread {
        private final Socket socket;

        ManejadorMaestro(Socket socket) {
            this.socket = socket;
        }

        public void run() {
            try (DataInputStream dis = new DataInputStream(socket.getInputStream());
                 DataOutputStream dos = new DataOutputStream(socket.getOutputStream())) {
                
                String tipo = dis.readUTF();
                
                if ("CLIENT".equals(tipo)) {
                    dos.writeUTF("SLAVE");
                    dos.writeUTF("127.0.0.1");
                    dos.writeInt(PUERTO_CHAT);
                    dos.writeInt(0);
                    dos.flush();
                    System.out.println("Cliente local redirigido a chat local");
                }
            } catch (IOException e) {
            }
        }
    }

    private static String resolverHostLocal() {
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (UnknownHostException e) {
            return "127.0.0.1";
        }
    }

    static class ManejadorCliente extends Thread {
        private Socket socket;
        private DataInputStream dis;
        private DataOutputStream dos;
        private String nombre;

        public ManejadorCliente(Socket socket) {
            this.socket = socket;
        }

        public void run() {
            try {
                dis = new DataInputStream(socket.getInputStream());
                dos = new DataOutputStream(socket.getOutputStream());

                dos.writeUTF("CONECTADO: Por favor, ingresa tu nombre:");
                dos.flush();
                nombre = dis.readUTF();

                synchronized (clientes) {
                    clientes.add(dos);
                }

                enviarATodos("MSG", ">>> " + nombre + " se ha unido al chat.");
                System.out.println("Usuario registrado: " + nombre);

                while (true) {
                    String tipo = dis.readUTF();

                    if (tipo.equals("MSG")) {
                        String mensaje = dis.readUTF();
                        enviarATodos("MSG", nombre + ": " + mensaje);
                    } else if (tipo.equals("FILE")) {
                        String nombreArchivo = dis.readUTF();
                        long tamano = dis.readLong();

                        enviarATodosArchivoHeader(nombreArchivo, tamano);

                        byte[] buffer = new byte[4096];
                        int leido;
                        long restante = tamano;

                        while (restante > 0 && (leido = dis.read(buffer, 0, (int) Math.min(buffer.length, restante))) != -1) {
                            enviarATodosArchivoBytes(buffer, leido);
                            restante -= leido;
                        }
                        System.out.println(nombre + " distribuyó el archivo: " + nombreArchivo);
                    }
                }
            } catch (IOException e) {
                System.out.println("Conexión perdida con: " + (nombre != null ? nombre : "Desconocido"));
            } finally {
                desconectar();
            }
        }

        private void desconectar() {
            try {
                synchronized (clientes) {
                    clientes.remove(dos);
                }
                if (nombre != null) {
                    enviarATodos("MSG", "<<< " + nombre + " ha salido del chat.");
                }
                socket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }

        private void enviarATodos(String tipo, String mensaje) {
            synchronized (clientes) {
                for (DataOutputStream cliente : clientes) {
                    try {
                        cliente.writeUTF(tipo);
                        cliente.writeUTF(mensaje);
                        cliente.flush();
                    } catch (IOException e) {
                    }
                }
            }
        }

        private void enviarATodosArchivoHeader(String nombreArchivo, long tamano) {
            synchronized (clientes) {
                for (DataOutputStream cliente : clientes) {
                    try {
                        cliente.writeUTF("FILE");
                        cliente.writeUTF(nombreArchivo);
                        cliente.writeLong(tamano);
                        cliente.flush();
                    } catch (IOException e) {
                    }
                }
            }
        }

        private void enviarATodosArchivoBytes(byte[] buffer, int leido) {
            synchronized (clientes) {
                for (DataOutputStream cliente : clientes) {
                    try {
                        cliente.write(buffer, 0, leido);
                        cliente.flush();
                    } catch (IOException e) {
                    }
                }
            }
        }
    }
}