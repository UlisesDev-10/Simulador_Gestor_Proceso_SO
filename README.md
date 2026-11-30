# Simulador de Gestor de Procesos para Sistemas Operativos

Simulador de un gestor de procesos de sistema operativo desarrollado en Rust. Implementa el ciclo de vida completo de procesos sobre PCB, asignación de recursos limitados (1 CPU y 4096 MB de RAM) con detección de conflictos y prevención de interbloqueos mediante el Algoritmo del Banquero, planificación multi-algoritmo (FCFS, SJF, Round Robin y Prioridades), comunicación y sincronización concurrente (canales `mpsc` y semáforos contadores en productor-consumidor), registro cronológico de eventos e interfaces CLI interactiva y gráfica nativa (`eframe` / `egui`).

## Información del Curso

- **Materia:** Sistemas Operativos
- **Institución:** Universidad Autónoma de Tamaulipas
- **Semestre:** 2026-3 6° "K"
- **Profesor(es):** Muñoz Quintero Dante Adolfo

## Integrantes del Equipo

- Alejo Rocher Ulises Alfredo
- Ramirez Garcia Daniel

## Componentes Implementados

1. **Operaciones sobre procesos (`core::process`)**: Creación individual y por lote, suspensión, reanudación y terminación normal/forzada con `Pcb`, `ProcessState` (`New`, `Ready`, `Running`, `Waiting`, `Terminated`), `ExitReason` (`Normal`, `Error`, `Deadlock`, `UserKill`) y PID único atómico (`AtomicU32`).
2. **Asignación de recursos (`core::resource`)**: `ResourcePool` de 1 núcleo de CPU y 4096 MB de RAM con solicitud/liberación atómica, detección de conflictos, cola de espera de RAM (`Waiting → Ready` automática al liberarse memoria) y **Algoritmo del Banquero** (`check_safe_state`, `evaluate_banker_request`) para prevención de interbloqueos.
3. **Algoritmos de planificación (`core::scheduler`)**: `FCFS`, `SJF`, `Round Robin` (quantum configurable) y `Por prioridad` con cambio de algoritmo en caliente y reordenamiento automático de la cola de listos.
4. **Comunicación y sincronización (`ipc`)**: Canales `IpcChannel` sobre `std::sync::mpsc` y semáforo contador `Semaphore` sobre `Arc<(Mutex<u32>, Condvar)>`, demostrados mediante el problema clásico **Productor-Consumidor** con buffer acotado de capacidad 3 sin condiciones de carrera.
5. **Terminación y registro de eventos (`core` y `ui::logger`)**: Liberación inmediata de CPU/RAM al terminar y `Logger` desacoplado sobre `mpsc` con marcas temporales `HH:MM:SS.mmm`.
6. **Interfaces de usuario (`ui::cli` y `src/bin/gui.rs`)**:
   - **CLI interactiva** (`cargo run`): menú completo con selección inicial de algoritmo, creación individual/por lote, control de estados, verificación del Banquero, IPC y log de eventos.
   - **GUI de escritorio nativa** (`cargo run --bin gui`): interfaz oscura con `eframe`/`egui` conectada directamente a `Simulator`, con generador aleatorio de `N` procesos, cola de espera de RAM, bloqueos E/S simulados y ejecución automática del Algoritmo del Banquero e IPC en `Ejecutar Auto`.

## Arquitectura del Repositorio

```text
Simulador_Gestor_Proceso_SO/
├── Cargo.toml
├── LICENSE
├── README.md
├── src/
│   ├── main.rs                 # Punto de entrada de la CLI interactiva
│   ├── lib.rs                  # Reexportación de módulos públicos
│   ├── bin/
│   │   └── gui.rs              # Interfaz gráfica de escritorio nativa (eframe / egui)
│   ├── core/
│   │   ├── mod.rs              # Orquestador central (Simulator)
│   │   ├── process.rs          # Pcb, ProcessState, ExitReason, PID atómico
│   │   ├── scheduler.rs        # Scheduler y algoritmos (FCFS, SJF, RR, Priority)
│   │   └── resource.rs         # ResourcePool y Algoritmo del Banquero
│   ├── ipc/
│   │   ├── mod.rs
│   │   ├── channel.rs          # Comunicación mediante canales mpsc
│   │   └── semaphore.rs        # Semáforo contador (Arc<Mutex<u32>> + Condvar)
│   └── ui/
│       ├── mod.rs
│       ├── cli.rs              # Menú interactivo de línea de comandos
│       └── logger.rs           # Registro cronológico de eventos
├── tests/                      # Pruebas de integración (scheduler, resource, ipc)
├── examples/                   # Casos demostrativos (productor_consumidor, round_robin_demo)
├── benches/                    # Benchmarks de planificación
├── docs/                       # Documentación y diagramas
└── capturas/                   # Capturas de pantalla de ejecución
```

## Requisitos

- Rust (toolchain estable con `rustc` y `cargo`; núcleo `core`/`ipc`/`ui` con librería estándar de Rust y crate `eframe` para el binario `gui`).

## Ejecución

```bash
# Ejecutar la interfaz gráfica de escritorio nativa (eframe / egui)
cargo run --bin gui

# Ejecutar el simulador en modo CLI interactiva
cargo run

# Ejecutar pruebas unitarias y de integración
cargo test

# Ejecutar ejemplos demostrativos
cargo run --example productor_consumidor
cargo run --example round_robin_demo

# Ejecutar benchmarks de planificación
cargo bench
```
