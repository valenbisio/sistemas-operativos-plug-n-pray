#include "kernel_planificacion.h" 

//t_config* config;

uint32_t generador_pid = 0;

extern sem_t sem_cpu_libre;

void iniciar_planificador(){
    
    cola_new = queue_create();
    cola_exit = queue_create();
    cola_block = queue_create();

    // FIX: faltaba inicializar lista global
    lista_procesos_global = list_create();
    //lista_mutex_global = list_create(); tenemos lista_mutex
    
    pthread_mutex_init(&mutex_lista_mutex, NULL);
    pthread_mutex_init(&mutex_lista_global, NULL);
    pthread_mutex_init(&mutex_cola_new, NULL);
    pthread_mutex_init(&mutex_cola_ready, NULL);
    pthread_mutex_init(&mutex_cola_exit, NULL);
    pthread_mutex_init(&mutex_cola_block, NULL);

     crear_cola_ready();

    // FIX: inicializar lista de CPUs (antes faltaba → SEGFAULT)
    cpus = list_create();
    pthread_mutex_init(&mutex_cpus, NULL);

    sem_init(&sem_procesos_new, 0, 0);
    sem_init(&sem_procesos_ready, 0, 0);
    sem_init(&sem_cpu_libre, 0, 0);

    lista_interfaces_io = list_create();
    pthread_mutex_init(&mutex_lista_io, NULL);
      
    // pongo para crear el hilo despues de inicializar las estructuras y creo que estaba alrevez tipo la funcion se llamaba hilo_planificador_corto_plazo abajo
    pthread_t hilo_planificador;
    pthread_create(&hilo_planificador, NULL, hilo_planificador_corto_plazo, NULL); 
    pthread_detach(hilo_planificador);

    pthread_t hilo_largo_plazo;
    pthread_create(&hilo_largo_plazo, NULL, hilo_planificador_largo_plazo, NULL);
    pthread_detach(hilo_largo_plazo);

    log_info(logger, "Planificador inciliazado correctamente.");
}

void  crear_cola_ready(){
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");

    if (strcmp(algoritmo, "CMN") == 0) {
        algoritmos_por_cola = config_get_array_value(config, "QUEUES_ALGORITHMS");
    
        cantidad_colas = 0;
        while (algoritmos_por_cola[cantidad_colas] != NULL)
            cantidad_colas++;

        colas_ready = malloc(sizeof(t_queue*) * cantidad_colas);
        for (int i = 0; i < cantidad_colas; i++)
            colas_ready[i] = queue_create();

    } else {
        cantidad_colas = 1;
        colas_ready = malloc(sizeof(t_queue*));
        colas_ready[0] = queue_create();
    }
}

void iniciar_nuevo_proceso(char* path_instrucciones, uint32_t prioridad){
    t_pcb* nuevo_proceso = malloc(sizeof(t_pcb));

    nuevo_proceso->pid               = generador_pid++;
    nuevo_proceso->estado            = NEW;
    nuevo_proceso->prioridad         = prioridad;
    nuevo_proceso->prioridad_actual  = prioridad;
    nuevo_proceso->program_counter   = 0;
    nuevo_proceso->tiempo_ejecutado  = 0;
    nuevo_proceso->tiempo_bloqueo_pendiente = 0;
    nuevo_proceso->contexto          = NULL;
    nuevo_proceso->recurso_esperando = NULL;

    log_info(logger, "## (%d) Se crea el proceso - Estado: NEW", nuevo_proceso->pid);

    solicitar_creacion_en_memoria(nuevo_proceso->pid, path_instrucciones);

    pthread_mutex_lock(&mutex_lista_global);
    list_add(lista_procesos_global, nuevo_proceso);
    pthread_mutex_unlock(&mutex_lista_global);

    pthread_mutex_lock(&mutex_cola_new);
    queue_push(cola_new, nuevo_proceso);
    pthread_mutex_unlock(&mutex_cola_new);

    sem_post(&sem_procesos_new);
}

void solicitar_creacion_en_memoria(uint32_t pid, char* path_instrucciones) {
    t_paquete* paquete = crear_paquete(INICIAR_ESTRUCTURAS_MEMORIA);
   
    agregar_a_paquete(paquete, &pid, sizeof(uint32_t));

    int tamanio_path = strlen(path_instrucciones) + 1;
    agregar_a_paquete(paquete, path_instrucciones, tamanio_path);
    enviar_paquete(paquete, fd_kernel_memory);
    eliminar_paquete(paquete);
}

void pasar_a_ready(t_pcb* pcb){
    if (colas_ready == NULL) {
        log_error(logger, "ERROR CRITICO: colas_ready no inicializado");
        return;
    }

    char* estado_anterior = estado_a_string(pcb->estado);
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");

    //lo metemos en ready
    pthread_mutex_lock(&mutex_cola_ready);
    if (strcmp(algoritmo, "CMN") == 0) {
        int prio = pcb->prioridad_actual;

        // Validar que la prioridad esté en rango
        if (prio < 0 || prio >= cantidad_colas) {
            log_error(logger, "## (%d) Prioridad %d fuera de rango. Proceso ignorado.", pcb->pid, prio);
            pthread_mutex_unlock(&mutex_cola_ready);
            return;
        }
        queue_push(colas_ready[prio], pcb);
    } else {
        queue_push(colas_ready[0], pcb);
    }

    pcb->estado = READY;
    log_info(logger, "## (%d) Pasa del estado %s al estado READY", pcb->pid, estado_anterior);
    pthread_mutex_unlock(&mutex_cola_ready);

    loguear_cola_ready();

    char* preemption = config_get_string_value(config, "QUEUE_PREEMPTION");
    if (strcmp(algoritmo, "CMN") == 0 && strcmp(preemption, "TRUE") == 0) {
        chequear_desalojo_por_prioridad(pcb);
    }

    sem_post(&sem_procesos_ready);
}

void chequear_desalojo_por_prioridad(t_pcb* pcb_nuevo) {
    pthread_mutex_lock(&mutex_cpus);

    for (int i = 0; i < list_size(cpus); i++) {
        t_cpu* cpu = list_get(cpus, i);

        if (!cpu->libre && cpu->proceso_actual != NULL) {
            t_pcb* en_ejecucion = cpu->proceso_actual;

            // Si el proceso nuevo tiene MAYOR prioridad (número menor)
            if ((int)pcb_nuevo->prioridad_actual < (int)en_ejecucion->prioridad_actual) {
                log_info(logger,
                    "## (%d) Prioridad: %d - Desalojado por cola más prioritaria por el proceso %d con prioridad %d",
                    en_ejecucion->pid, en_ejecucion->prioridad_actual,
                    pcb_nuevo->pid, pcb_nuevo->prioridad_actual);

                enviar_interrupcion_cpu(cpu->socket, DESALOJO_PRIORIDAD);
                // El proceso desalojado volverá por DEVOLUCION_EXIT o DESALOJO_RR
                // y será reencolado por planificador_desalojar_proceso()
            }
        }
    }

    pthread_mutex_unlock(&mutex_cpus);
}

//funcion auxiliar para el list_map
static uint32_t* extraer_pid(t_pcb* pcb) {
    uint32_t* pid = malloc(sizeof(uint32_t));
    *pid = pcb->pid;
    return pid;
}

void loguear_cola_ready() {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");

    pthread_mutex_lock(&mutex_cola_ready);

    for (int i = 0; i < cantidad_colas; i++) {
        t_list* pids_list = list_map(colas_ready[i]->elements, (void*) extraer_pid);

        char* pids_string = string_from_format("[");
        for (int j = 0; j < list_size(pids_list); j++) {
            uint32_t* pid = list_get(pids_list, j);
            string_append_with_format(&pids_string, "%d", *pid);
            if (j < list_size(pids_list) - 1)
                string_append(&pids_string, ", ");
        }
        string_append(&pids_string, "]");

        log_info(logger, "Cola Ready %s (prio %d): %s", algoritmo, i, pids_string);

        list_destroy_and_destroy_elements(pids_list, free);
        free(pids_string);
    }

    pthread_mutex_unlock(&mutex_cola_ready);
}

static t_pcb* pop_proceso_mas_prioritario() {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");

    if (strcmp(algoritmo, "CMN") == 0) {
        for (int i = 0; i < cantidad_colas; i++) {
            if (!queue_is_empty(colas_ready[i])) {
                return queue_pop(colas_ready[i]);
            }
        }
        return NULL;
    } else {
        // FIFO o RR: cola única
        return queue_pop(colas_ready[0]);
    }
}

void* hilo_planificador_corto_plazo(void* arg) {
    while(1) {
        // Esperamos que haya un proceso en READY y una CPU libre
        sem_wait(&sem_procesos_ready);
        sem_wait(&sem_cpu_libre);

        pthread_mutex_lock(&mutex_cola_ready);
        t_pcb* pcb = pop_proceso_mas_prioritario();
        pthread_mutex_unlock(&mutex_cola_ready);

        if (pcb != NULL)
            pasar_a_exec(pcb);
    }
    return NULL;
}

void* hilo_planificador_largo_plazo(void* arg) {
    while(1) {
        sem_wait(&sem_procesos_new);

        pthread_mutex_lock(&mutex_cola_new);
        t_pcb* pcb = queue_pop(cola_new);
        pthread_mutex_unlock(&mutex_cola_new);

        log_info(logger, "## PID: %d - Sale de estado NEW", pcb->pid);

        pasar_a_ready(pcb);
    }
    return NULL;
}

void pasar_a_exec(t_pcb* pcb){
    pcb->estado = EXEC;
    log_info(logger, "## (%d) Pasa del estado READY al estado EXEC", pcb->pid);

    t_cpu* cpu = obtener_cpu_libre();

    // FIX: antes perdías el proceso si no había CPU
    if(cpu == NULL){
        pcb->estado = READY; // volver a READY antes de encolar
        pasar_a_ready(pcb);
        sem_post(&sem_cpu_libre);
        return;
    }
    pthread_mutex_lock(&mutex_cpus); // FIX: proteger acceso
    cpu->libre = false;
    cpu->proceso_actual = pcb;

    pcb->estado = EXEC;
    pthread_mutex_unlock(&mutex_cpus);

    enviar_pid_cpu(cpu->socket, pcb->pid);

    //para RR
    iniciar_quantum(pcb, cpu->socket);
}

void enviar_interrupcion_cpu(int socket_cpu, int motivo_interrupcion) {
    if (send(socket_cpu, &motivo_interrupcion, sizeof(int), 0) == -1) {
        log_error(logger, "Error al enviar la interrupción a la CPU");
    } else {
        log_warning(logger, "Señal de interrupción (%d) enviada a la CPU", motivo_interrupcion);
    }
}

void* timer_quantum(void* arg) {
    t_args_quantum* args = (t_args_quantum*) arg;
    int q_id_inicio = args->pcb->quantum_id;
    int quantum_ms = config_get_int_value(config, "RR_QUANTUM");
    
    usleep(quantum_ms * 1000);
    
    pthread_mutex_lock(&mutex_lista_global);
    if (args->pcb->estado == EXEC && args->pcb->quantum_id == q_id_inicio) {
        log_info(logger, "## (%d) - Desalojado por fin de quantum", args->pcb->pid);
        enviar_interrupcion_cpu(args->socket_cpu, DESALOJO_RR);
    }
    pthread_mutex_unlock(&mutex_lista_global);

    free(args);
    return NULL;
}

void iniciar_quantum(t_pcb* pcb, int socket_cpu) {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    bool usar_rr = false;
    
    if (strcmp(algoritmo, "RR") == 0) {
        usar_rr = true;
    } else if (strcmp(algoritmo, "CMN") == 0) {
        int prio = pcb->prioridad_actual;
        if (prio >= 0 && prio < cantidad_colas &&
            strcmp(algoritmos_por_cola[prio], "RR") == 0) {
            usar_rr = true;
        }
    }

    if (usar_rr) {
        pcb->quantum_id++;
        t_args_quantum* args = malloc(sizeof(t_args_quantum));
        args->pcb = pcb;
        args->socket_cpu = socket_cpu;
        pthread_t hilo_timer;
        pthread_create(&hilo_timer, NULL, timer_quantum, args);
        pthread_detach(hilo_timer);
    }
}

void planificador_finalizar_proceso(t_contexto* ctx, int socket_cpu, t_motivo_exit motivo) {
    t_pcb* pcb = buscar_pcb_por_pid(ctx->pid);
    if (pcb == NULL) {
        log_error(logger, "PCB no encontrado para PID %d", ctx->pid);
        destruir_contexto(ctx);
        return;
    }
    // pcb->contexto = ctx; // 1. Actualizar contexto
    actualizar_contexto_en_pcb(pcb, ctx);

    // 2. Cambiar estado
    pcb->estado = EXIT;

    // 3. Liberar recursos del proceso
    liberar_mutex_por_fin_proceso(pcb); 
    
    // 4. Liberar CPU
    marcar_cpu_libre(socket_cpu);

    char* motivo_str;
    switch (motivo) {
        case MOTIVO_EXIT:            motivo_str = "EXIT";       break;
        case MOTIVO_SEG_FAULT:       motivo_str = "SEG_FAULT";  break;
        case MOTIVO_CORRUP_MEM:      motivo_str = "CORRUP_MEM"; break; //(corrupción de memoria)
        default:                     motivo_str = "DESCONOCIDO";break;
    }

    log_info(logger, "## (%d) Pasa del estado EXEC al estado EXIT", pcb->pid);
    log_info(logger, "## (%d) finalizó su ejecución con motivo de %s", pcb->pid, motivo_str); //Respeta los logs

    // 5. Pasar a cola EXIT
    pthread_mutex_lock(&mutex_cola_exit);
    queue_push(cola_exit, pcb);
    pthread_mutex_unlock(&mutex_cola_exit);

    //log_info(logger, "PID: %d - Estado Anterior: EXEC - Estado Actual: EXIT", pcb->pid);
}

t_pcb* buscar_pcb_por_pid(int pid_buscado) {
    
    // Función auxiliar anidada que compara los PIDs
    bool coincide_pid(void* elemento) {
        t_pcb* pcb = (t_pcb*) elemento;
        return pcb->pid == pid_buscado;
    }

    pthread_mutex_lock(&mutex_lista_global);
    t_pcb* pcb_encontrado = list_find(lista_procesos_global, coincide_pid);
    pthread_mutex_unlock(&mutex_lista_global);

    return pcb_encontrado;
}

void marcar_cpu_libre(int socket_cpu){

    pthread_mutex_lock(&mutex_cpus); // FIX: proteger lista

    for(int i = 0; i < list_size(cpus); i++){
        t_cpu* cpu = list_get(cpus, i);
        if(cpu->socket == socket_cpu){
            cpu->libre = true;              // FIX: faltaba
            cpu->proceso_actual = NULL;     // FIX: faltaba
            break;
        }
    }

    pthread_mutex_unlock(&mutex_cpus);

    sem_post(&sem_cpu_libre);
}

void actualizar_contexto_en_pcb(t_pcb* pcb, t_contexto* ctx) {
    pcb->program_counter = ctx->PC; 

    if (pcb->contexto == NULL) { // FIX: inicializar si no existe
        pcb->contexto = malloc(sizeof(t_contexto));
    }

    pcb->contexto->PC = ctx->PC;
    pcb->contexto->registros.AX = ctx->registros.AX;
    pcb->contexto->registros.BX = ctx->registros.BX;
    pcb->contexto->registros.CX = ctx->registros.CX;
    pcb->contexto->registros.DX = ctx->registros.DX;
    pcb->contexto->registros.EAX = ctx->registros.EAX;
    pcb->contexto->registros.EBX = ctx->registros.EBX;
    pcb->contexto->registros.ECX = ctx->registros.ECX;
    pcb->contexto->registros.EDX = ctx->registros.EDX;
    pcb->contexto->registros.SI = ctx->registros.SI;
    pcb->contexto->registros.DI = ctx->registros.DI;
}

void pasar_a_exit(t_pcb* pcb) {
    log_info(logger, "## (%d) Pasa del estado EXEC al estado EXIT", pcb->pid);
    pcb->estado = EXIT;

    pthread_mutex_lock(&mutex_cola_exit);
    queue_push(cola_exit, pcb);
    pthread_mutex_unlock(&mutex_cola_exit);

}

void planificador_desalojar_proceso(t_contexto* ctx) {
    t_pcb* pcb_desalojado = buscar_pcb_por_pid(ctx->pid);

    if (pcb_desalojado != NULL) {
        actualizar_contexto_en_pcb(pcb_desalojado, ctx);

        log_info(logger, "## (%d) - Desalojado por fin de quantum", pcb_desalojado->pid);
        log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", pcb_desalojado->pid);
        
        pcb_desalojado->estado = READY;

        pthread_mutex_lock(&mutex_cola_ready);
        char* alg = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
        if (strcmp(alg, "CMN") == 0) {
            int prio = pcb_desalojado->prioridad_actual;
        if (prio >= 0 && prio < cantidad_colas)
            queue_push(colas_ready[prio], pcb_desalojado);
        } else {
            queue_push(colas_ready[0], pcb_desalojado);
        }
        pthread_mutex_unlock(&mutex_cola_ready);

        loguear_cola_ready();
        sem_post(&sem_procesos_ready);
        sem_post(&sem_cpu_libre);

    } else {
        log_error(logger, "Se intentó desalojar un PID %d que no existe en el sistema.", ctx->pid);
    }
    destruir_contexto(ctx);
}
