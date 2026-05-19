#include "kernel_scheduler.h"

t_log* logger;
t_config* config;

extern int fd_cpu;
extern int fd_kernel_memory;

t_queue* cola_new;
t_queue** colas_ready;
t_queue* cola_exit;
t_queue* cola_block;

int cantidad_colas;
char** algoritmos_por_cola;

pthread_mutex_t mutex_cola_new;
pthread_mutex_t mutex_cola_ready;
pthread_mutex_t mutex_cola_exit;
pthread_mutex_t mutex_cola_block;
pthread_mutex_t mutex_lista_io;

sem_t sem_procesos_new;
sem_t sem_procesos_ready;
sem_t sem_cpu_libre;


t_list* lista_interfaces_io;
t_list* lista_procesos_global;
pthread_mutex_t mutex_lista_global;

int main(int argc, char* argv[]) {
    // 1. Validaciones iniciales
    if (argc < 3) {
        printf("Uso: %s [CONFIG] [PATH_PROCESO]\n", argv[0]);
        return EXIT_FAILURE;
    }

    // 2. Inicialización de módulos internos
    iniciar_configuracion(argv[1]);
    iniciar_logger();
    iniciar_planificador();
    iniciar_lista_mutexes();
    

    // 3. Conexiones iniciales 
    conectar_a_kernel_memory(); 

     //crear proceso inicial con prioridad máxima, CUALQUIER PROBLEMA COMENTAR!
    iniciar_nuevo_proceso(argv[2], 0);
    

    // 4. Puesta en marcha del servidor
    ejecutar_servidor_kernel(); 

    // 5. Cleanup 
    terminar_kernel();
    return EXIT_SUCCESS;
}

void* atender_cliente_scheduler(void* arg)
{
    int socket = *(int*) arg;
    free(arg);

	//Recibir handshake
    int modulo;
    if (recv(socket, &modulo, sizeof(int), MSG_WAITALL)<=0){
		log_error(logger, "Error al recibir handshake. Cortando conexión.");
        close(socket);
        return NULL;
	}

    t_io_interfaz* io_conectada = NULL;

	//Loggear
    switch(modulo) {
        case MOD_CPU:
            // recibimos el id
            int id_cpu;
            if(recv(socket, &id_cpu, sizeof(int), MSG_WAITALL) <= 0) {
                log_error(logger, "Error al recibir ID CPU");
                close(socket);
                return NULL;
            }

            // registramos como disponible a la cpu
            fd_cpu = socket;
            agregar_cpu(socket); 
            
            log_info(logger, "## CPU %d Conectada", id_cpu);             
            

            // 3. Avisar al planificador que hay una CPU nueva
            
            sem_post(&sem_cpu_libre);

            break;
        
        case MOD_IO:
            char* nombre_io_recibido = recibir_string(socket);
            log_info(logger, "## IO Conectada: %s", nombre_io_recibido);
            
            io_conectada = malloc(sizeof(t_io_interfaz));
            io_conectada->nombre = string_duplicate(nombre_io_recibido); 
            io_conectada->socket_cliente = socket;
            io_conectada->cola_espera = queue_create(); 
            pthread_mutex_init(&(io_conectada->mutex_cola), NULL); 

            pthread_mutex_lock(&mutex_lista_io);
            list_add(lista_interfaces_io, io_conectada);
            pthread_mutex_unlock(&mutex_lista_io);

            free(nombre_io_recibido);
            break;
        
        default:
            log_warning(logger, "Se conectó módulo desconocido");
            break;
    
    }
        
	//ATIENDO PETICIONES
	while (1) {
        int cod_op = recibir_operacion(socket);
        
        if (cod_op == -1) {
            log_warning(logger, "El cliente %d se desconectó.", modulo);
            break; 
        }
		switch (cod_op) {
            case INIT_PROC:{
                int pid_padre      = recibir_entero(socket);
                char* path         = recibir_string(socket);
                uint32_t prioridad = (uint32_t) recibir_entero(socket);

                log_info(logger, "## (%d) - Solicitó syscall: INIT_PROC", pid_padre);

                iniciar_nuevo_proceso(path, prioridad);

                free(path);
                break;
            }
            
            case DEVOLUCION_EXIT: {
                t_list* datos = recibir_paquete(socket);
                t_contexto* ctx = (t_contexto*) list_get(datos, 0);
                t_motivo_exit motivo = *(t_motivo_exit*) list_get(datos, 1);
                planificador_finalizar_proceso(ctx, socket, motivo);
                list_destroy(datos); // no destroy_elements porque usamos ctx
                break;
            }
            case DESALOJO_RR: {
                t_contexto* ctx = recibir_contexto(socket);
                planificador_desalojar_proceso(ctx);
                break;
            }
            case DESALOJO_PRIORIDAD: {
                t_contexto* ctx = recibir_contexto(socket);
                planificador_desalojar_proceso(ctx);  // misma lógica de reencolar
                break;
            }
            case OP_IO_SLEEP:   handle_io_sleep(socket);              break;
            case OP_IO_STDIN:   handle_io_stdin(socket);              break;
            case OP_IO_STDOUT:  handle_io_stdout(socket);             break;
            case FIN_IO:        handle_io_fin(socket, io_conectada);  break;
            case OP_MUTEX_CREATE: {
                t_list* datos = recibir_paquete(socket); // socket_cliente
                t_contexto* ctx = (t_contexto*) list_get(datos, 0);
                char* nombre_mutex = (char*)list_get(datos, 1); 

                t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
                actualizar_contexto_en_pcb(pcb, ctx);
                crear_mutex(pcb, nombre_mutex);
                enviar_contexto_a_cpu(pcb, socket); 

                list_destroy_and_destroy_elements(datos, free);
                break;
            }
            case OP_MUTEX_LOCK:{
                t_list* datos = recibir_paquete(socket);
                t_contexto* ctx = (t_contexto*) list_get(datos, 0);
                char* nombre_mutex = (char*) list_get(datos, 1); 
        
                t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
                actualizar_contexto_en_pcb(pcb, ctx);
                mutex_lock(pcb, nombre_mutex, socket); 

                if (pcb->estado == EXEC) {
                    enviar_contexto_a_cpu(pcb, socket); 
                }

                list_destroy_and_destroy_elements(datos, free);
                break;
            }
            case OP_MUTEX_UNLOCK: {
                t_list* datos = recibir_paquete(socket);
                t_contexto* ctx = (t_contexto*) list_get(datos, 0);
                char* nombre_mutex = (char*) list_get(datos, 1);
        
                t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
                actualizar_contexto_en_pcb(pcb, ctx);
                mutex_unlock(pcb, nombre_mutex, socket); 
                enviar_contexto_a_cpu(pcb, socket); 

                list_destroy_and_destroy_elements(datos, free);
                break;
            }
            case MENSAJE:{
                recibir_mensaje(socket);
                break;
            }
            case PAQUETE:{
                t_list* lista = recibir_paquete(socket);
                log_info(logger, "Me llegaron valores en paquete.");
                
                void iterator (char* value){
                    log_info(logger, "%s", value);
                }
                list_iterate(lista, (void*) iterator);
                list_destroy_and_destroy_elements(lista, free);                
                break;
            }  
            default:{
                log_warning(logger, "Operacion desconocida.");
                break;
            }
        }
    }
	close(socket); 
    return NULL;
}

void conectar_a_kernel_memory(){

	char *ip = config_get_string_value(config, "IP_KERNEL_MEMORY");
	char *puerto = config_get_string_value(config, "PUERTO_KERNEL_MEMORY");

	fd_kernel_memory = crear_conexion(ip, puerto);
	if(fd_kernel_memory == -1){
		log_error(logger, "Error al conectar con Kernel Memory");
		exit(EXIT_FAILURE);
	}
	//LE DECIMOS QUE SOMOS EL CIENTE SCHEDULER AL SERVIDOR
	t_modulo mi_identidad = MOD_KERNEL;

	send(fd_kernel_memory, &mi_identidad, sizeof(t_modulo), 0); //Para el siguiente checkpoint quizas haya que hacer un enviar_hndshake
    log_info(logger, "## Conectado a Kernel Memory");
}

void despachar_proceso(t_pcb* pcb, int fd_cpu) {
    // 1. Cambiamos el estado del PCB administrativo
    pcb->estado = EXEC;
    log_info(logger, "## (%d) Pasa del estado READY al estado EXEC", pcb->pid);

    // 2. Le enviamos SOLAMENTE el PID a la CPU [cite: 257]
    // La CPU, al recibir esto, sabrá que debe pedirle el contexto al KM
    send(fd_cpu, &(pcb->pid), sizeof(int), 0);
}

/*void enviar_proceso_a_cpu(int socket_cpu, t_contexto* ctx) {
    t_paquete* paquete = crear_paquete(PEDIR_CONTEXTO);
    enviar_paquete(paquete, socket_cpu);
    eliminar_paquete(paquete);
}*/

void iniciar_configuracion(char* path) {
    config = config_create(path);
    if (config == NULL) {
        fprintf(stderr, "Error: No se pudo cargar el config\n");
        exit(EXIT_FAILURE);
    }
}

void iniciar_logger() {
    char* log_level_str = config_get_string_value(config, "LOG_LEVEL");
    t_log_level log_level = log_level_from_string(log_level_str);
    logger = log_create("kernel.log", "KERNEL", 1, log_level);
}

void destruir_interfaz_io(void* elemento) {
    t_io_interfaz* io = (t_io_interfaz*) elemento;
    
    free(io->nombre); 
    queue_destroy_and_destroy_elements(io->cola_espera, free); 
    pthread_mutex_destroy(&(io->mutex_cola)); 
    free(io); 
}

void terminar_kernel() {
    queue_destroy_and_destroy_elements(cola_new, free); 
    for(int i = 0; i < cantidad_colas; i++) {
    queue_destroy_and_destroy_elements(colas_ready[i], free);
    }
    free(colas_ready);
    free(algoritmos_por_cola);
    queue_destroy_and_destroy_elements(cola_exit, free);

    pthread_mutex_destroy(&mutex_cola_new);
    pthread_mutex_destroy(&mutex_cola_ready);
    pthread_mutex_destroy(&mutex_cola_exit);

    sem_destroy(&sem_procesos_new);
    sem_destroy(&sem_procesos_ready);
    sem_destroy(&sem_cpu_libre);

    list_destroy_and_destroy_elements(lista_interfaces_io, destruir_interfaz_io);
    pthread_mutex_destroy(&mutex_lista_io);

    config_destroy(config);
    log_destroy(logger);
}

void ejecutar_servidor_kernel() {
    char* ip = config_get_string_value(config, "IP_ESCUCHA");
    char* puerto = config_get_string_value(config, "PUERTO_ESCUCHA");

    int server_fd = iniciar_servidor(ip, puerto); 
    log_info(logger, "Kernel Scheduler listo para recibir conexiones");

    while (1) {
        int socket_cliente = esperar_cliente(server_fd); 
        if (socket_cliente != -1) {
            log_info(logger, "Se conectó un nuevo cliente");
            
            int* socket_ptr = malloc(sizeof(int));
            *socket_ptr = socket_cliente;
            
            pthread_t hilo;
            pthread_create(&hilo, NULL, atender_cliente_scheduler, socket_ptr); // [cite: 1583]
            pthread_detach(hilo);
        } else {
            log_error(logger, "Error al aceptar un cliente");
        }
    }
}

void enviar_pid_cpu(int socket_cpu, int pid) {
    op_code codigo = EJECUTAR_PROCESO;

    send(socket_cpu, &codigo, sizeof(op_code), 0);
    send(socket_cpu, &pid, sizeof(int), 0);
    
    log_info(logger, "## Proceso PID %d enviado a CPU (Socket: %d)", pid, socket_cpu);

}

void enviar_contexto_a_cpu(t_pcb* pcb, int socket_cpu) {
    // el proceso sigue ejecutando, lo devolvemos a la CPU
    enviar_pid_cpu(socket_cpu, pcb->pid);
    iniciar_quantum(pcb, socket_cpu);
}





