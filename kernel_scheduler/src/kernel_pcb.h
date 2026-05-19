#ifndef PCB_H
#define PCB_H

//#include "/home/utnso/Desktop/tp-2026-1c-Fuga-de-Memoria/utils/src/utils/protocolos/protocolo.h"
#include <stdint.h> 
#include <commons/collections/queue.h>
#include "utils/protocolos/protocolo.h"
#include "utils/conexiones/conexiones.h"

typedef enum {
    NEW,
    READY,
    EXEC,
    BLOCK,
    SUSP_BLOCK,
    SUSP_READY,
    EXIT
} t_estado;

typedef struct {
    char* nombre;    
    int socket_cliente;     
    t_queue* cola_espera;   
    pthread_mutex_t mutex_cola; 
    bool ocupado;
} t_io_interfaz;

typedef struct {
    uint32_t pid;
    uint32_t prioridad;
    uint32_t program_counter;
    int prioridad_actual; // no se usa aún en CP2 -> desalojo de prioridades
    int tiempo_bloqueo_pendiente;
    t_estado estado;
    t_contexto* contexto;
    uint32_t io_dir_logica;
    int io_tamanio;
    int io_op_pendiente;

    // para RR
    int tiempo_ejecutado;
    int quantum_id;

    // para IO / bloqueo
    char* recurso_esperando; // mutex o IO
} t_pcb;

t_pcb* crear_pcb(int pid, uint32_t prioridad);

char* estado_a_string(t_estado e);

#endif