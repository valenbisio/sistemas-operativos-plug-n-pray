#ifndef KERNEL_SCHEDULER_H
#define KERNEL_SCHEDULER_H

#include <commons/collections/queue.h>
#include <commons/collections/list.h>
#include <semaphore.h>
#include <pthread.h>

#include <pthread.h>
#include <commons/log.h>
#include <commons/string.h>

#include "utils/conexiones/conexiones.h"
#include "utils/protocolos/protocolo.h"
#include "kernel_planificacion.h"
#include "kernel_pcb.h"
#include "kernel_io.h"

extern t_list* lista_procesos_global;
extern pthread_mutex_t mutex_lista_global;

// --- COLAS DE ESTADOS ---
extern t_queue* cola_new;

extern t_queue** colas_ready;
extern int cantidad_colas;
extern char** algoritmos_por_cola;

extern t_queue* cola_exit;
extern t_queue* cola_block;

// --- MUTEX PARA PROTEGER LAS COLAS ---
extern pthread_mutex_t mutex_cola_new;
extern pthread_mutex_t mutex_cola_ready;
extern pthread_mutex_t mutex_cola_block;
extern pthread_mutex_t mutex_cola_exit;
extern t_list* lista_mutex;
extern pthread_mutex_t mutex_lista_mutex;
extern pthread_mutex_t mutex_lista_io;

// --- SEMÁFOROS DE PLANIFICACIÓN ---
extern sem_t sem_procesos_new;
extern sem_t sem_procesos_ready;
extern sem_t sem_cpu_libre;

// --- ESTRUCTURAS DE I/O ---
extern t_list* lista_interfaces_io;
extern pthread_mutex_t mutex_lista_io;

extern t_log* logger;
extern int fd_kernel_memory; 



void conectar_a_kernel_memory();
void iniciar_configuracion(char* path);
void iniciar_logger();
void iniciar_planificador();
void ejecutar_servidor_kernel();
void *atender_cliente_scheduler(void* arg);

void enviar_pid_cpu(int socket_cpu, int pid);
//void enviar_io_sleep(int socket_io, int pid, int tiempo_bloqueo);
void enviar_contexto_a_cpu(t_pcb* pcb, int socket_cpu);

void destruir_interfaz_io(void* elemento);
void terminar_kernel();

//MUTEX
void iniciar_lista_mutexes(void);



#endif

