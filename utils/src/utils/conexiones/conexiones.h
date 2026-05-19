#ifndef UTILS_H_
#define UTILS_H_

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <errno.h>
#include <netdb.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>

#include<commons/config.h>
#include<commons/log.h>
#include<commons/collections/list.h>
#include<assert.h>
#include<pthread.h>

#include "utils/protocolos/protocolo.h"


extern int fd_scheduler;
extern int fd_kernel_memory;
extern int fd_memory_stick;
extern int fd_cpu;

typedef enum 
{
	MENSAJE,
    PAQUETE,
    INICIAR_ESTRUCTURAS_MEMORIA, 
    OP_LECTURA, 
    OP_ESCRITURA, 
    DESALOJO_RR,
    DESALOJO_PRIORIDAD,
    FIN_PROCESO, 
    DEVOLUCION_EXIT,
    DEVOLUCION_IO,
    FIN_IO,
    EJECUTAR_PROCESO,

    //codigos que cpu le pasa al scheduler para finalizar / solicitar syscall
    DESALOJO_PROCESO,
    PAUSAR_POR_SYSCALL,

    // CODIGOS DE OPERACION DE LA IO
    PETICION_IO_SLEEP,
    PETICION_IO_STDIN,   
    PETICION_IO_STDOUT,  
    OP_IO_SLEEP,         
    OP_IO_STDIN,         
    OP_IO_STDOUT,        

    // CODIGOS DE OPERACION DE MUTEX
    OP_MUTEX_CREATE,
    OP_MUTEX_LOCK,
    OP_MUTEX_UNLOCK,
    

    NUEVO_CONTEXTO,
    //para pedir contexto al kerney memory
    INIT_PROC,
    FETCH_INSTRUCCION,
    PEDIR_ESPACIO_LIBRE,
    LEER_MEMORIA,
    ESCRIBIR_MEMORIA,
    PEDIR_CONTEXTO,
    GUARDAR_CONTEXTO

}op_code;




//OP_IO_SLEEP/STDIN/STDOUT son los códigos que la CPU manda al KS cuando ejecuta una syscall de IO. Son los que el switch de atender_cliente_scheduler recibe.
//PETICION_IO_SLEEP/STDIN/STDOUT son los códigos que el KS manda al módulo IO para pedirle que ejecute la operación. Son los que el switch del módulo IO recibe.
typedef struct
{
	int size;
	void* stream;
} t_buffer;

typedef struct
{
	op_code codigo_operacion;
	t_buffer* buffer;
} t_paquete;


char* recibir_string(int socket_cliente);
int recibir_entero(int socket_cliente);
t_contexto* recibir_contexto(int socket_cliente);
void destruir_contexto(t_contexto* ctx);

//FUNCIONES SERVIDOR


void* recibir_buffer(int*, int);

int iniciar_servidor(char* ip, char* puerto);
int esperar_cliente(int socket_servidor);
t_list* recibir_paquete(int);
void recibir_mensaje(int);
int recibir_operacion(int);

//FUNCIONES CLIENTE

int crear_conexion(char* ip, char* puerto);
void enviar_mensaje(char* mensaje, int socket_cliente);
void crear_buffer(t_paquete* paquete);
t_paquete* crear_paquete(op_code operacion);
void agregar_a_paquete(t_paquete* paquete, void* valor, int tamanio);
void enviar_paquete(t_paquete* paquete, int socket_cliente);
void liberar_conexion(int socket_cliente);
void eliminar_paquete(t_paquete* paquete);
void* serializar_paquete(t_paquete* paquete, int bytes);


#endif 
