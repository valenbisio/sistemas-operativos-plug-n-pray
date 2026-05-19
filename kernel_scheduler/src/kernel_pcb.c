#include "kernel_pcb.h"
#include <stdlib.h>

t_pcb* crear_pcb(int pid, uint32_t prioridad) {
    t_pcb* pcb = malloc(sizeof(t_pcb));
    pcb->pid = pid;
    pcb->prioridad = prioridad;
    pcb->prioridad_actual = prioridad;
    pcb->estado = NEW;
    pcb->program_counter = 0;
    pcb->tiempo_ejecutado = 0;
    pcb->tiempo_bloqueo_pendiente = 0;
    pcb->io_op_pendiente = -1;
    pcb->io_tamanio = 0;       
    pcb->io_dir_logica = 0;    
    pcb->quantum_id = 0; 

    pcb->contexto = NULL; // FIX: evitar basura en puntero

    pcb->recurso_esperando = NULL;
    return pcb;
}

char* estado_a_string(t_estado e) {
    switch(e) {
        case NEW:        return "NEW";
        case READY:      return "READY";
        case EXEC:       return "EXEC";
        case BLOCK:      return "BLOCK";
        case SUSP_BLOCK: return "SUSP. BLOCK";
        case SUSP_READY: return "SUSP. READY";
        case EXIT:       return "EXIT";
        default:         return "DESCONOCIDO";
    }
}