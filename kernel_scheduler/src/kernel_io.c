#include "kernel_io.h"

// Helpers internos

t_io_interfaz* buscar_interfaz_por_nombre(char* nombre_buscado) {
    bool coincide(void* elem) {
        return string_equals_ignore_case(((t_io_interfaz*)elem)->nombre, nombre_buscado);
    }
    pthread_mutex_lock(&mutex_lista_io);
    t_io_interfaz* io = list_find(lista_interfaces_io, coincide);
    pthread_mutex_unlock(&mutex_lista_io);
    return io;
}
 
// Encola el pcb, manda la petición solo si es el primero en la cola.
// La función de envío concreta se pasa como callback para no repetir el lock.
/*static void encolar_y_despachar_si_primero(t_io_interfaz* io, t_pcb* pcb,
                                            void (*fn_enviar)(t_io_interfaz*, t_pcb*)) {
    pthread_mutex_lock(&io->mutex_cola);
    queue_push(io->cola_espera, pcb);
    if (queue_size(io->cola_espera) == 1)
        fn_enviar(io, pcb);
    pthread_mutex_unlock(&io->mutex_cola);
}*/  //NO LA USAMOS EN NINGUNA PARTE

// Despacha la siguiente petición al módulo IO (se llama después de hacer pop en FIN_IO).
void despachar_siguiente_en_io(t_io_interfaz* io) {
    pthread_mutex_lock(&io->mutex_cola);
    if (!queue_is_empty(io->cola_espera)) {
        t_pcb* siguiente = queue_peek(io->cola_espera);
 
        switch (siguiente->io_op_pendiente) { // para que esto funcione l pcb tiene que tener el parametro io_op_pendiente 
                                              // Para que el siguiente proceso tenga la informacion de si se conecta otro IO que tipo de IO es 
            case OP_IO_SLEEP:
                log_info(logger, "Enviando a I/O %s petición de SLEEP (PID %d)", io->nombre, siguiente->pid);
                enviar_io_sleep(io->socket_cliente, siguiente->pid, siguiente->tiempo_bloqueo_pendiente);
                break;
 
            case OP_IO_STDIN:
                log_info(logger, "Enviando a I/O %s petición de STDIN (PID %d)", io->nombre, siguiente->pid);
                enviar_io_stdin(io->socket_cliente, siguiente->pid, siguiente->io_tamanio);
                break;
 
            case OP_IO_STDOUT:
                log_info(logger, "Enviando a I/O %s petición de STDOUT (PID %d)", io->nombre, siguiente->pid);
                
                // Pedimos la lectura a Kernel Memory JUSTO antes de enviarla
                void* buf = solicitar_lectura_kernel_memory(siguiente->pid, siguiente->io_dir_logica, siguiente->io_tamanio);
                
                if (buf != NULL) {
                    enviar_io_stdout(io->socket_cliente, siguiente->pid, buf, siguiente->io_tamanio);
                    free(buf); 
                } else {
                    log_error(logger, "Fallo lectura de memoria para STDOUT del PID %d", siguiente->pid);
                }
                break;

            default:
                log_error(logger, "El PID %d tiene una operación I/O pendiente desconocida (%d)", siguiente->pid, siguiente->io_op_pendiente);
                break;
        }
    }
    pthread_mutex_unlock(&io->mutex_cola);
}

// Handlers de syscall
void handle_io_sleep(int socket) {
    // recibimos el paquete con contexto, nombre_io y tiempo
    t_list* datos = recibir_paquete(socket);

    t_contexto* ctx_ptr = (t_contexto*) list_get(datos, 0);
    t_contexto* ctx = malloc(sizeof(t_contexto));
    *ctx = *ctx_ptr;

    char* nombre_io = string_duplicate((char*) list_get(datos, 1));
    int tiempo_ms = *(int*) list_get(datos, 2);

    list_destroy_and_destroy_elements(datos, free);

    log_info(logger, "## (%d) - Solicitó syscall: SLEEP", ctx->pid);

    t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
    if (pcb == NULL) {
        log_error(logger, "## (%d) PCB no encontrado", ctx->pid);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }
    actualizar_contexto_en_pcb(pcb, ctx);

    t_io_interfaz* io = buscar_interfaz_por_nombre(nombre_io);
    if (io == NULL) {
        log_error(logger, "## (%d) Interfaz '%s' no encontrada. Finalizando.", pcb->pid, nombre_io);
        pasar_a_exit(pcb);
        sem_post(&sem_cpu_libre);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }

    pcb->estado = BLOCK;
    pcb->io_op_pendiente = OP_IO_SLEEP;
    pcb->tiempo_bloqueo_pendiente = tiempo_ms;
    log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", pcb->pid);
    log_info(logger, "PID: %d - Bloqueado por: %s", pcb->pid, nombre_io);

    pthread_mutex_lock(&io->mutex_cola);
    queue_push(io->cola_espera, pcb);
    int size = queue_size(io->cola_espera);
    pthread_mutex_unlock(&io->mutex_cola);

    if (size == 1) {
        despachar_siguiente_en_io(io);
    }

    marcar_cpu_libre(socket);
    free(nombre_io);
    destruir_contexto(ctx);
}

void handle_io_stdin(int socket) {
    // recibimos el paquete con contexto, nombre_io, dir_logica y tamanio
    t_list* datos = recibir_paquete(socket);

    t_contexto* ctx_ptr = (t_contexto*) list_get(datos, 0);
    t_contexto* ctx = malloc(sizeof(t_contexto));
    *ctx = *ctx_ptr;

    char* nombre_io = string_duplicate((char*) list_get(datos, 1));
    uint32_t dir_logica = *(uint32_t*) list_get(datos, 2);
    int tamanio = *(int*) list_get(datos, 3);

    list_destroy_and_destroy_elements(datos, free);

    log_info(logger, "## (%d) - Solicitó syscall: STDIN", ctx->pid);

    t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
    if (pcb == NULL) {
        log_error(logger, "## (%d) PCB no encontrado", ctx->pid);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }
    actualizar_contexto_en_pcb(pcb, ctx);

    t_io_interfaz* io = buscar_interfaz_por_nombre(nombre_io);
    if (io == NULL) {
        log_error(logger, "## (%d) Interfaz '%s' no encontrada. Finalizando.", pcb->pid, nombre_io);
        pasar_a_exit(pcb);
        marcar_cpu_libre(socket);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }

    pcb->estado = BLOCK;
    pcb->io_op_pendiente = OP_IO_STDIN;
    pcb->io_tamanio = tamanio;
    pcb->io_dir_logica = dir_logica;
    log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", pcb->pid);
    log_info(logger, "PID: %d - Bloqueado por: %s", pcb->pid, nombre_io);

    pthread_mutex_lock(&io->mutex_cola);
    queue_push(io->cola_espera, pcb);
    int size = queue_size(io->cola_espera);
    pthread_mutex_unlock(&io->mutex_cola);

    if (size == 1) {
        despachar_siguiente_en_io(io);
    }

    marcar_cpu_libre(socket);
    free(nombre_io);
    destruir_contexto(ctx);
}

void handle_io_stdout(int socket) {
    // recibimos el paquete con contexto, nombre_io, dir_logica y tamanio
    t_list* datos = recibir_paquete(socket);

    t_contexto* ctx_ptr = (t_contexto*) list_get(datos, 0);
    t_contexto* ctx = malloc(sizeof(t_contexto));
    *ctx = *ctx_ptr;

    char* nombre_io = string_duplicate((char*) list_get(datos, 1));
    uint32_t dir_logica = *(uint32_t*) list_get(datos, 2);
    int tamanio = *(int*) list_get(datos, 3);

    list_destroy_and_destroy_elements(datos, free);

    log_info(logger, "## (%d) - Solicitó syscall: STDOUT", ctx->pid);

    t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
    if (pcb == NULL) {
        log_error(logger, "## (%d) PCB no encontrado", ctx->pid);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }
    actualizar_contexto_en_pcb(pcb, ctx);

    t_io_interfaz* io = buscar_interfaz_por_nombre(nombre_io);
    if (io == NULL) {
        log_error(logger, "## (%d) Interfaz '%s' no encontrada. Finalizando.", pcb->pid, nombre_io);
        pasar_a_exit(pcb);
        marcar_cpu_libre(socket);
        free(nombre_io);
        destruir_contexto(ctx);
        return;
    }

    pcb->estado = BLOCK;
    pcb->io_op_pendiente = OP_IO_STDOUT;
    pcb->io_tamanio = tamanio;
    pcb->io_dir_logica = dir_logica;
    log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", pcb->pid);
    log_info(logger, "PID: %d - Bloqueado por: %s", pcb->pid, nombre_io);

    pthread_mutex_lock(&io->mutex_cola);
    queue_push(io->cola_espera, pcb);
    int size = queue_size(io->cola_espera);
    pthread_mutex_unlock(&io->mutex_cola);

    if (size == 1) {
        despachar_siguiente_en_io(io);
    }

    marcar_cpu_libre(socket);
    free(nombre_io);
    destruir_contexto(ctx);
}

void handle_io_fin(int socket, t_io_interfaz* io_conectada) {
    if (io_conectada == NULL) {
        log_error(logger, "FIN_IO recibido pero no hay IO asociada al socket");
        return;
    }
 
    t_list* datos = recibir_paquete(socket);
    int pid_terminado = *(int*) list_get(datos, 0);
    list_destroy_and_destroy_elements(datos, free);

    // Sacar el proceso que terminó la IO
    pthread_mutex_lock(&io_conectada->mutex_cola);
    t_pcb* pcb_despertado = queue_pop(io_conectada->cola_espera);
    pthread_mutex_unlock(&io_conectada->mutex_cola);
 
    if (pcb_despertado == NULL || (int)pcb_despertado->pid != pid_terminado) {
        log_error(logger, "FIN_IO: PID %d no coincide con el frente de la cola", pid_terminado);
        return;
    }
 
    // Si fue STDIN: la IO devuelve los bytes leídos → el KS los escribe en KM
    if (pcb_despertado->io_op_pendiente == OP_IO_STDIN) {
        int bytes;
        void* datos = recibir_buffer(&bytes, socket); 
        solicitar_escritura_kernel_memory(pcb_despertado->pid, pcb_despertado->io_dir_logica, datos, bytes);
        free(datos);
    }
    // STDOUT y SLEEP: no requieren acción extra en FIN_IO
 
    // Pasar a READY
    pcb_despertado->estado = READY;
    log_info(logger, "## (%d) finalizó IO y pasa a READY / SUSP. READY", pcb_despertado->pid);
    log_info(logger, "## (%d) Pasa del estado BLOCK al estado READY", pcb_despertado->pid);
 
    pasar_a_ready(pcb_despertado);
 
    // Despachar el siguiente en la cola de esta IO
    despachar_siguiente_en_io(io_conectada);
}

// Envío de peticiones a los módulos IO
void enviar_io_sleep(int socket_io, int pid, int tiempo_ms) {
    t_paquete* p = crear_paquete(PETICION_IO_SLEEP);
    agregar_a_paquete(p, &pid,       sizeof(int));
    agregar_a_paquete(p, &tiempo_ms, sizeof(int));
    enviar_paquete(p, socket_io);
    eliminar_paquete(p);
}
 
void enviar_io_stdin(int socket_io, int pid, int tamanio) {
    t_paquete* p = crear_paquete(PETICION_IO_STDIN);
    agregar_a_paquete(p, &pid,     sizeof(int));
    agregar_a_paquete(p, &tamanio, sizeof(int));
    enviar_paquete(p, socket_io);
    eliminar_paquete(p);
}
 
void enviar_io_stdout(int socket_io, int pid, void* buffer, int tamanio) {
    t_paquete* p = crear_paquete(PETICION_IO_STDOUT);
    agregar_a_paquete(p, &pid,     sizeof(int));
    agregar_a_paquete(p, &tamanio, sizeof(int));
    agregar_a_paquete(p, buffer,   tamanio);
    enviar_paquete(p, socket_io);
    eliminar_paquete(p);
}

// Comunicación con Kernel Memory

void* solicitar_lectura_kernel_memory(int pid, uint32_t dir_logica, int tamanio) {
    t_paquete* p = crear_paquete(LEER_MEMORIA);
    agregar_a_paquete(p, &pid,        sizeof(int));
    agregar_a_paquete(p, &dir_logica, sizeof(uint32_t));
    agregar_a_paquete(p, &tamanio,    sizeof(int));
    enviar_paquete(p, fd_kernel_memory);
    eliminar_paquete(p);
 
    int tamanio_buffer;
    void* buffer = recibir_buffer(&tamanio_buffer, fd_kernel_memory);
    return buffer;
}
 
void solicitar_escritura_kernel_memory(int pid, uint32_t dir_logica, void* datos, int tamanio) {
    t_paquete* p = crear_paquete(ESCRIBIR_MEMORIA);
    agregar_a_paquete(p, &pid,        sizeof(int));
    agregar_a_paquete(p, &dir_logica, sizeof(uint32_t));
    agregar_a_paquete(p, &tamanio,    sizeof(int));
    agregar_a_paquete(p, datos,       tamanio);
    enviar_paquete(p, fd_kernel_memory);
    eliminar_paquete(p);
 
    // Esperar confirmación del KM
    int ok;
    recv(fd_kernel_memory, &ok, sizeof(int), MSG_WAITALL);
}
