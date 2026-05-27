import java.io.*; // Importa clases para manejo de entrada/salida (archivos, streams)
import java.net.*; // Importa clases para comunicación en red (sockets)
import java.util.ArrayList;
import java.util.List;

public class ClienteChat {
    
    // Dirección IP del servidor maestro
    private static final String HOST_MAESTRO = "localhost"; 
    
    // Puerto en el que escucha el maestro
    private static final int PUERTO_MAESTRO = 4000;

    public static void main(String[] args) {
        try {
            String hostMaestro = args.length > 0 ? args[0] : HOST_MAESTRO;
            int puertoMaestro = args.length > 1 ? Integer.parseInt(args[1]) : PUERTO_MAESTRO;

            String[] destino = pedirServidorEsclavo(hostMaestro, puertoMaestro);
            if (destino == null) {
                return;
            }

            String hostEsclavo = destino[0];
            int puertoEsclavo = Integer.parseInt(destino[1]);

            Socket socket = new Socket(hostEsclavo, puertoEsclavo);
            System.out.println("Conectado al servidor esclavo en " + hostEsclavo + ":" + puertoEsclavo);

            // Flujo de entrada: recibe datos del servidor
            final DataInputStream dis = new DataInputStream(socket.getInputStream());
            
            // Flujo de salida: envía datos al servidor
            final DataOutputStream dos = new DataOutputStream(socket.getOutputStream());
            
            // Permite leer lo que el usuario escribe en consola
            BufferedReader teclado = new BufferedReader(new InputStreamReader(System.in));

            // 1. MANEJO DEL NOMBRE (Handshake síncrono antes del hilo)
            // El servidor solicita el nombre del usuario
            System.out.println(dis.readUTF()); // "Ingresa tu nombre:"
            
            // El usuario escribe su nombre
            String nombre = teclado.readLine();
            
            // Se envía el nombre al servidor
            dos.writeUTF(nombre);

            // 2. INICIAR HILO DE RECEPCIÓN
            // Se crea un hilo para escuchar mensajes del servidor constantemente
            Thread hiloReceptor = new Thread(() -> {
                try {
                    // Mientras el hilo no sea interrumpido, sigue escuchando
                    while (!Thread.currentThread().isInterrupted()) {
                        // Se recibe el tipo de mensaje
                        String tipo = dis.readUTF();

                        // Si es un mensaje de texto
                        if (tipo.equals("MSG")) {
                            System.out.println(dis.readUTF());
                        } 
                        // Si es un archivo
                        else if (tipo.equals("FILE")) {
                            // Se recibe el nombre del archivo
                            String nombreArchivo = dis.readUTF();
                            
                            // Se recibe el tamaño del archivo
                            long tamano = dis.readLong();

                            // Se crea un archivo local con prefijo "recibido_"
                            File f = new File("recibido_" + nombreArchivo);
                            
                            // Se escribe el archivo recibido en disco
                            try (FileOutputStream fos = new FileOutputStream(f)) {
                                byte[] buffer = new byte[4096]; // Buffer de lectura
                                int leido;
                                long restante = tamano;

                                // Se lee el archivo en bloques hasta completar su tamaño
                                while (restante > 0 && (leido = dis.read(buffer, 0, (int)Math.min(buffer.length, restante))) != -1) {
                                    fos.write(buffer, 0, leido);
                                    restante -= leido;
                                }
                            }
                            // Mensaje de confirmación
                            System.out.println("[SISTEMA] Archivo guardado como: " + f.getName());
                        }
                    }
                } catch (IOException e) {
                    // Si ocurre un error, se asume desconexión del servidor
                    System.out.println("Desconectado del servidor.");
                }
            });
            
            // Se inicia el hilo receptor
            hiloReceptor.start();

            // 3. BUCLE PRINCIPAL DE ENVÍO
            System.out.println("Comandos:");
            System.out.println("  /file <ruta> - Enviar archivo");
            System.out.println("  /priv <usuario> <mensaje> - Enviar mensaje privado");
            System.out.println("  /salir - Desconectarse del chat");
            
            String texto;
            // Lee continuamente lo que el usuario escribe
            while ((texto = teclado.readLine()) != null) {
                
                // Comando para salir del chat
                if (texto.equalsIgnoreCase("/salir")) {
                    dos.writeUTF("MSG");
                    dos.writeUTF("/salir");
                    break;
                }
                // Si el usuario quiere enviar un archivo
                else if (texto.startsWith("/file ")) {
                    enviarArchivo(texto.substring(6), dos);
                }
                // Si el usuario quiere enviar un mensaje privado
                else if (texto.startsWith("/priv ")) {
                    String[] partes = texto.substring(6).split(" ", 2);
                    if (partes.length < 2) {
                        System.out.println("Uso: /priv <usuario> <mensaje>");
                    } else {
                        dos.writeUTF("PRIV");
                        dos.writeUTF(partes[0]); // destinatario
                        dos.writeUTF(partes[1]); // mensaje
                    }
                } else {
                    // Enviar mensaje de texto
                    dos.writeUTF("MSG");
                    dos.writeUTF(texto);
                }
            }

            // Cerrar recursos
            socket.close();
            System.out.println("Desconectado del servidor.");

        } catch (IOException e) {
            // Manejo de error si no se puede conectar al servidor
            System.err.println("No se pudo conectar con el servidor: " + e.getMessage());
        }
    }

    private static String[] pedirServidorEsclavo(String hostMaestro, int puertoMaestro) {
        List<String[]> servidoresAlternos = new ArrayList<>();
        
        try (Socket socketMaestro = new Socket(hostMaestro, puertoMaestro);
             DataInputStream dis = new DataInputStream(socketMaestro.getInputStream());
             DataOutputStream dos = new DataOutputStream(socketMaestro.getOutputStream())) {

            dos.writeUTF("CLIENT");
            dos.flush();

            String respuesta = dis.readUTF();
            if ("NO_SLAVE".equals(respuesta)) {
                System.out.println("No hay servidores esclavos disponibles.");
                return null;
            }

            if (!"SLAVE".equals(respuesta)) {
                System.out.println("Respuesta inesperada del maestro: " + respuesta);
                return null;
            }

            String hostEsclavo = dis.readUTF();
            int puertoEsclavo = dis.readInt();
            int cantidadAlternos = dis.readInt();
            
            for (int i = 0; i < cantidadAlternos; i++) {
                String hostAlt = dis.readUTF();
                int puertoAlt = dis.readInt();
                servidoresAlternos.add(new String[]{hostAlt, String.valueOf(puertoAlt)});
            }
            
            return new String[]{hostEsclavo, String.valueOf(puertoEsclavo)};
        } catch (IOException e) {
    System.err.println("No se pudo consultar al maestro: " + e.getMessage());
    e.printStackTrace(); // Esto mostrará el stack trace completo
    return null;
}
    }

    // Método para enviar archivos al servidor
    private static void enviarArchivo(String ruta, DataOutputStream dos) {
        
        // Se crea el objeto archivo con la ruta proporcionada
        File archivo = new File(ruta);
        
        // Validación: verificar si el archivo existe y no es un directorio
        if (!archivo.exists() || archivo.isDirectory()) {
            System.out.println("Error: El archivo no existe o la ruta es inválida.");
            return;
        }

        try {
            // Indica al servidor que se enviará un archivo
            dos.writeUTF("FILE");
            
            // Envía el nombre del archivo
            dos.writeUTF(archivo.getName());
            
            // Envía el tamaño del archivo
            dos.writeLong(archivo.length());

            // Se abre el archivo para lectura
            try (FileInputStream fis = new FileInputStream(archivo)) {
                byte[] buffer = new byte[4096]; // Buffer de lectura
                int leido;
                
                // Se envía el archivo en bloques
                while ((leido = fis.read(buffer)) != -1) {
                    dos.write(buffer, 0, leido);
                }
            }
            
            // Confirmación de envío exitoso
            System.out.println("Archivo '" + archivo.getName() + "' enviado con éxito.");
        
        } catch (IOException e) {
            // Manejo de error al enviar archivo
            System.out.println("Error al enviar archivo: " + e.getMessage());
        }
    }
}