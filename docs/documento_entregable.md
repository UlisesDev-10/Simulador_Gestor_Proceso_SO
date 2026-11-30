# Simulador de Gestor de Procesos para Sistemas Operativos

**Implementación en Rust · Documento Técnico y Demostración Funcional**

> **Nota de formato para exportación a PDF:** Configurar la página en tamaño **Carta (`21.5 × 28 cm` / Letter)** y exportar todo el contenido en un único archivo `.pdf` antes de entregar (ej. `docs/entregable_final.pdf`).

---

## Portada

| Campo | Detalle |
| :--- | :--- |
| **Proyecto** | Simulador de Gestor de Procesos para Sistemas Operativos |
| **Materia** | Sistemas Operativos |
| **Institución** | Universidad Autónoma de Tamaulipas |
| **Semestre / Grupo** | 2026-3 · 6° "K" |
| **Profesor(es)** | Muñoz Quintero Dante Adolfo |
| **Integrantes** | Alejo Rocher Ulises Alfredo · Ramirez Garcia Daniel |
| **Repositorio** | https://github.com/UlisesDev-10/Simulador_Gestor_Proceso_SO |
| **Fecha de entrega** | 30 noviembre 2026 |

*El presente documento constituye el entregable técnico y de demostración funcional del proyecto integrador para la materia de Sistemas Operativos. Incluye los objetivos, el diseño arquitectónico, los fragmentos comentados del código fuente real en Rust, el plan de evidencias funcionales, las conclusiones del equipo y las referencias consultadas.*

---

## Sección 1. Introducción

Los sistemas operativos modernos ejecutan múltiples procesos de manera concurrente sobre un conjunto acotado de recursos físicos, principalmente núcleos de procesador (CPU) y memoria principal (RAM). Para mantener la estabilidad y equidad del sistema, el núcleo debe administrar el ciclo de vida de cada proceso, aplicar políticas de planificación, evitar conflictos e interbloqueos en la asignación de recursos y proveer mecanismos seguros de comunicación y sincronización entre hilos o procesos.

Con el fin de trasladar estos conceptos teóricos a una implementación verificable, en este proyecto se desarrolló un **Simulador de Gestor de Procesos** en el lenguaje de programación **Rust** (edición 2024). Se eligió Rust por su sistema de tipos estricto y su modelo de propiedad (*ownership*), que garantizan seguridad en memoria y ausencia de carreras de datos en tiempo de compilación al trabajar con primitivas de concurrencia como `AtomicU32`, `Arc<Mutex<T>>`, `Condvar` y canales `std::sync::mpsc`.

El simulador sigue una arquitectura modular en tres capas (`core`, `ipc` y `ui`) con el núcleo y la comunicación desarrollados únicamente sobre la biblioteca estándar de Rust. Incorpora gestión completa del Bloque de Control de Proceso (PCB) con validación de transiciones de estado, un pool de recursos limitados (`1 CPU` y `4096 MB` de RAM) con cola de espera de memoria y verificación de estado seguro mediante el **Algoritmo del Banquero**, cuatro algoritmos de planificación seleccionables dinámicamente (**FCFS**, **SJF**, **Round Robin** con *quantum* configurable y **Por Prioridades**), comunicación mediante canales `mpsc` y sincronización con semáforos contadores demostrada en el problema clásico del **productor-consumidor**. Para su operación y demostración dispone tanto de una interfaz interactiva en terminal (CLI, binario por defecto en `src/main.rs`) como de una interfaz gráfica de escritorio nativa desarrollada con `eframe` / `egui` (`src/bin/gui.rs`), respaldadas por un registro cronológico de eventos (`ui::logger`) y una suite de 20 pruebas automatizadas.

El documento se organiza como sigue: la **Sección 2** define el objetivo general y los objetivos específicos; la **Sección 3** describe la arquitectura, los diagramas del sistema y las decisiones de diseño; la **Sección 4** presenta los fragmentos clave del código fuente comentado por módulo; la **Sección 5** detalla los escenarios de demostración funcional con los espacios reservados para capturas; la **Sección 6** expone las conclusiones del equipo y el trabajo futuro; y la **Sección 7** reúne las referencias bibliográficas y técnicas.

---

## Sección 2. Objetivos

### Objetivo general

Diseñar e implementar en Rust un simulador modular de un gestor de procesos de sistema operativo que integre operaciones sobre el ciclo de vida de procesos, administración de recursos limitados con prevención de interbloqueos, planificación multi-algoritmo, comunicación y sincronización concurrente, terminación controlada con registro de causas e interfaces CLI y gráfica nativa para su monitoreo.

### Objetivos específicos

1. **Implementar operaciones completas sobre procesos mediante un PCB (`core::process`):** modelar la estructura `Pcb` con identificador único atómico (`AtomicU32`), prioridad, ráfagas de CPU (total, restante y usada), recursos asignados, demanda máxima, causa de salida y una máquina de estados estricta (`New`, `Ready`, `Running`, `Waiting`, `Terminated`) que soporte creación individual y por lote, suspensión, reanudación y terminación.
2. **Gestionar recursos limitados con detección de conflictos e interbloqueos (`core::resource`):** modelar un `ResourcePool` con `1 CPU` y `4096 MB` de RAM, solicitud/liberación atómica sin consumo parcial, cola de espera automática cuando la RAM está temporalmente llena (`Waiting → Ready` al liberarse memoria) y prevención de interbloqueos mediante el **Algoritmo del Banquero**.
3. **Implementar cuatro algoritmos de planificación con cambio en caliente (`core::scheduler`):** desarrollar **FCFS**, **SJF**, **Round Robin** (con *quantum* configurable) y **Por Prioridades**, simulando cambios de contexto y reordenando automáticamente la cola de listos al modificar la política activa.
4. **Proveer comunicación y sincronización concurrente (`ipc`):** implementar mensajería entre procesos mediante canales `std::sync::mpsc` (`IpcChannel`) y sincronización mediante semáforos contadores (`Semaphore`) basados en `Arc<(Mutex<u32>, Condvar)>`.
5. **Demostrar sincronización con el problema productor-consumidor:** coordinar dos hilos productores y un hilo consumidor sobre un buffer compartido de capacidad `3`, evidenciando bloqueos por buffer lleno/vacío y ausencia de condiciones de carrera.
6. **Manejar terminación de procesos y registro cronológico de eventos (`core` y `ui::logger`):** soportar terminación normal y forzada registrando las causas (`Normal`, `Error`, `Deadlock`, `UserKill`), liberando inmediatamente CPU/RAM y enviando eventos con marca temporal `HH:MM:SS.mmm` a través de un canal `mpsc` desacoplado.
7. **Ofrecer interfaces interactivas de operación y visualización (`ui::cli` y `src/bin/gui.rs`):** proporcionar una CLI interactiva para consola y una interfaz gráfica de escritorio nativa (`eframe`/`egui`) conectadas directamente al mismo orquestador `Simulator`.

---

## Sección 3. Diseño del sistema

### 3.1 Arquitectura general

El proyecto se estructura como un crate biblioteca (`simulador_gestor_procesos` en `src/lib.rs`) consumido por dos binarios ejecutables: la CLI interactiva (`src/main.rs`, binario por defecto) y la interfaz gráfica de escritorio nativa (`src/bin/gui.rs`). La lógica del simulador se divide en tres capas bien delimitadas: núcleo (`core`), comunicación entre procesos (`ipc`) e interfaz/registro (`ui`).

| Módulo / Binario | Archivo | Responsabilidad principal |
| :--- | :--- | :--- |
| `core` (`Simulator`) | `src/core/mod.rs` | Orquestador central: ciclo de vida, lotes, admisión en espera de RAM, despacho, pasos de CPU y coordinación con Banquero y `Logger`. |
| `core::process` | `src/core/process.rs` | `Pcb`, `ProcessState`, `ExitReason`, generación de PID con `AtomicU32` y validación de transiciones (`transition`, `suspend`, `resume`, `terminate`). |
| `core::scheduler` | `src/core/scheduler.rs` | `Scheduler`, `Algorithm` (`Fcfs`, `Sjf`, `RoundRobin`, `Priority`), cola `VecDeque<Pcb>` y reordenamiento dinámico. |
| `core::resource` | `src/core/resource.rs` | `ResourcePool` (`1 CPU`, `4096 MB`), solicitud/liberación atómica, `BankerProcess` y Algoritmo del Banquero (`check_safe_state`, `evaluate_banker_request`). |
| `ipc::channel` | `src/ipc/channel.rs` | `IpcChannel`, `IpcSender` y `Message` sobre `std::sync::mpsc` (`send`, `recv`, `try_recv`, `recv_timeout`, `drain`). |
| `ipc::semaphore` | `src/ipc/semaphore.rs` | `Semaphore` sobre `Arc<(Mutex<u32>, Condvar)>` (`wait`, `try_wait`, `signal`, `available`) y demostración `run_producer_consumer_demo`. |
| `ui::cli` | `src/ui/cli.rs` | Selección inicial de algoritmo, `CliCommand`, `parse_command`, menú interactivo (`[0]–[9]`), creación por lote y demo Banquero/IPC. |
| `ui::logger` | `src/ui/logger.rs` | `Logger` desacoplado sobre canal `mpsc` interno, `Event`, formato `HH:MM:SS.mmm` y tabla cronológica alineada dinámicamente. |
| Binario CLI | `src/main.rs` | Punto de entrada por defecto; parsea `--algo`/`--quantum` o solicita algoritmo inicial y cede el control a `ui::cli::run_menu`. |
| Binario GUI | `src/bin/gui.rs` | Aplicación de escritorio nativa con `eframe`/`egui` (`ProcessManagerApp`), generador aleatorio de `N` procesos y ejecución automática de E/S, Banquero e IPC. |

*Tabla 1. Módulos y binarios del simulador con sus responsabilidades.*

### 3.2 Diagrama general de módulos

La Figura 1 muestra las dependencias directas entre los puntos de entrada (`main.rs` y `bin/gui.rs`), la interfaz de usuario, el orquestador `Simulator`, el núcleo (`core`), los mecanismos de sincronización/mensajería (`ipc`) y el `Logger`.

```text
          +------------------------+        +------------------------+
          |      src/main.rs       |        |     src/bin/gui.rs     |
          |  (CLI por defecto)     |        |  (GUI nativa eframe)   |
          +-----------+------------+        +-----------+------------+
                      |                                 |
                      v                                 |
          +------------------------+                    |
          |        ui::cli         |                    |
          | (menú interactivo CLI) |                    |
          +-----------+------------+                    |
                      |                                 |
                      +----------------+----------------+
                                       |
                                       v
                      +---------------------------------+
                      |         core::Simulator         |
                      |      (Orquestador central)      |
                      +----+-----------+-----------+----+
                           |           |           |
             +-------------+           |           +-------------+
             |                         |                         |
             v                         v                         v
+-------------------------+ +---------------------+ +-------------------------+
|     core::scheduler     | |    core::resource   | |       ui::logger        |
| (VecDeque<Pcb>, FCFS,   | | (ResourcePool 1 CPU | |  (canal mpsc interno,   |
|  SJF, RR, Priority)     | |  4096 MB, Banquero) | |   Event + timestamps)   |
+------------+------------+ +----------+----------+ +-------------------------+
             |                         |
             +------------+------------+
                          |
                          v
             +-------------------------+
             |      core::process      |
             | (Pcb, ProcessState,     |
             |  ExitReason, AtomicU32) |
             +------------+------------+
                          |
             +------------+------------+
             |                         |
             v                         v
+-------------------------+ +-------------------------+
|      ipc::channel       | |     ipc::semaphore      |
| (IpcChannel, mpsc)      | | (Semaphore, Condvar,    |
|                         | |  Productor-Consumidor)  |
+-------------------------+ +-------------------------+
```

*Figura 1. Relaciones de dependencia entre módulos del simulador. Las flechas indican «depende de / invoca».*

### 3.3 Flujo de datos entre módulos

La Figura 2 describe el recorrido de datos desde la solicitud del usuario (en CLI o GUI) hasta la liberación de recursos y el registro final en el historial cronológico, incluyendo la ruta de admisión diferida cuando no hay RAM libre momentáneamente.

```text
Usuario (CLI o GUI eframe)
    |
    | solicitud: crear(nombre, prioridad, rafaga_ms, mem_mb)
    v
+------------------------+
|  ui::cli / bin/gui.rs  |  valida parámetros de entrada
+-----------+------------+
            |  create_process(...) o admit_or_wait_process(...)
            v
+------------------------+   request_memory(mem_mb)    +------------------------+
|    core::Simulator     | --------------------------> |     core::resource     |
|  crea Pcb::new(...)    | <-------------------------- |  verifica 4096 MB /    |
+-----+-------------+----+     Ok / Err(conflicto)     |  Algoritmo Banquero    |
      |             |                                  +------------------------+
      | [RAM libre] | [RAM temporalmente llena, <= 4096 MB]
      |             +-----------------------------------+
      v                                                 v
+------------------------+                   +------------------------+
|    core::scheduler     |                   |   Simulator::waiting   |
| enqueue(pcb) -> Ready  |                   | state=Waiting (0 MB)   |
+-----------+------------+                   +-----------+------------+
            |  next_process()                            ^
            |  request_cpu(1) -> Running                 | suspend_process()
            v                                            | (manual o E/S auto)
+------------------------+    wait() / signal()    +-----+------------------+
|   Simulator::running   | <---------------------> |     ipc::semaphore     |
|  execute_for(slice)    |    send() / recv()      |     ipc::channel       |
|  Running / Preempted   | <---------------------> +------------------------+
+-----------+------------+
            |  terminate(ExitReason) -> Terminated
            |  release(cpu, mem_mb)
            |  admit_waiting_memory_processes() -> Waiting -> Ready
            v
+------------------------+
|       ui::logger       |  Event { ts, pid, process_name, action } vía mpsc
+-----------+------------+
            |  flush() / format_log_table() / panel de eventos GUI
            v
    Terminal / Ventana GUI
```

*Figura 2. Flujo de datos durante el ciclo de vida completo de un proceso.*

### 3.4 Diagrama de componentes

La Figura 3 detalla las interfaces públicas (`pub fn`) y estructuras de datos que cruzan las fronteras de cada componente del crate.

```text
+-------------------------------+       +-----------------------------------+
|            ui::cli            |       |          src/bin/gui.rs           |
| [ select_initial_algorithm() ]|       | [ ProcessManagerApp (eframe) ]    |
| [ parse_command() ]           |       | [ generate_random_processes() ]   |
| [ parse_batch_specs() ]       |       | [ execute_one_step(is_auto) ]     |
| [ run_menu(&mut Simulator) ]  |       | [ start_live_producer_consumer() ]|
+---------------+---------------+       +-----------------+-----------------+
                |                                         |
                +--------------------+--------------------+
                                     |
                                     v
+---------------------------------------------------------------------------+
|                             core::Simulator                               |
| [ create_process() ]  [ admit_or_wait_process() ]  [ create_process_batch]|
| [ dispatch_next() ]   [ step() ]  [ run_all() ]    [ change_algorithm() ] |
| [ suspend_process() ] [ resume_process() ]         [ terminate() ]        |
| [ check_deadlock_safety() ]  [ request_resources_safe() ]                 |
| fields: scheduler, Arc<Mutex<ResourcePool>>, logger, running, waiting,    |
|         terminated                                                        |
+-------------------+-----------------------+-----------------------+-------+
                    |                       |                       |
                    v                       v                       v
+-----------------------+   +-----------------------+   +-----------------------+
|     core::process     |   |    core::scheduler    |   |    core::resource     |
| [ Pcb::new() ]        |   | [ enqueue() ]         |   | [ request() ]         |
| [ transition() ]      |   | [ next_process() ]    |   | [ release() ]         |
| [ suspend()/resume() ]|   | [ set_algorithm() ]   |   | [ check_safe_state() ]|
| [ execute_for() ]     |   | [ ordered_ready_... ] |   | [ evaluate_banker_.. ]|
| [ terminate() ]       |   | enum Algorithm        |   | struct ResourcePool   |
| struct Pcb            |   | VecDeque<Pcb>         |   | struct BankerProcess  |
| enum ProcessState     |   +-----------------------+   +-----------------------+
| enum ExitReason       |
+-----------+-----------+
            |
     +------+------+
     |             |
     v             v
+------------------+   +----------------------------+   +-----------------------+
|   ipc::channel   |   |       ipc::semaphore       |   |      ui::logger       |
| [ send() ]       |   | [ new(initial) ]           |   | [ log_event() ]       |
| [ recv() ]       |   | [ wait() / try_wait() ]    |   | [ flush() / events() ]|
| [ try_recv() ]   |   | [ signal() / available() ] |   | [ format_log_table() ]|
| [ drain() ]      |   | [ run_producer_consumer.. ]|   | [ print_log() ]       |
| struct Message   |   | Arc<(Mutex<u32>, Condvar)> |   | struct Event          |
| mpsc::{Tx, Rx}   |   +----------------------------+   | mpsc::{Tx, Rx}        |
+------------------+                                    +-----------------------+
```

*Figura 3. Diagrama de componentes con interfaces públicas y estructuras de datos principales.*

### 3.5 Diagrama de estados del proceso (PCB)

Cada proceso transita por cinco estados definidos en `enum ProcessState`. El método `Pcb::transition()` valida estrictamente las seis transiciones legales del ciclo de ejecución normal y rechaza cualquier salto inválido devolviendo `Err`. Adicionalmente, para soportar las operaciones administrativas requeridas, `Pcb::suspend()` permite suspender procesos activos (`Running` vía `transition` o `Ready`), `Simulator::admit_or_wait_process()` admite procesos en `Waiting` cuando falta memoria libre momentáneamente, y `Pcb::terminate()` distingue entre terminación normal (exclusiva desde `Running`) y terminación forzada (`UserKill`, `Deadlock`, `Error`) desde cualquier estado activo.

```text
+---------+     create_process()      +---------+
|   New   | ------------------------> |  Ready  | <-----------------------------+
+---------+                           +----+----+                               |
                                           |    ^                               |
                           dispatch_next() |    | preempt (quantum RR) /        |
                           [asigna 1 CPU]  |    | change_algorithm()            |
                                           v    | [libera 1 CPU]                |
                                      +---------+                               |
                                      | Running |                               |
                                      +----+----+                               |
                                           |    |                               |
          suspend_process() / bloqueo E/S  |    | terminate(Normal) /           |
          [libera 1 CPU, conserva RAM]     |    | terminate(UserKill/Error/...) |
                                           v    v [libera CPU + RAM]            |
                                      +---------+    +------------+             |
                                      | Waiting |    | Terminated |             |
                                      +----+----+    +------------+             |
                                           |                                    |
                                           | resume_process() /                 |
                                           | admit_waiting_memory_processes()   |
                                           +------------------------------------+
```

*Figura 4. Máquina de estados del proceso (`ProcessState`) y transiciones soportadas.*

### 3.6 Decisiones de diseño relevantes

- **Identificador único con `AtomicU32`:** `NEXT_PID` en `src/core/process.rs` utiliza `fetch_add(1, Ordering::SeqCst)` para asignar PIDs irrepetibles incluso desde hilos concurrentes (como los hilos del productor-consumidor) sin requerir un `Mutex` global.
- **Estados y causas de terminación como `enum`:** modelar `ProcessState`, `ExitReason`, `Algorithm` y `StepOutcome` como enumeraciones de Rust obliga al compilador a verificar *pattern matching* exhaustivo, eliminando estados no contemplados en tiempo de compilación.
- **Recursos protegidos con `Arc<Mutex<ResourcePool>>`:** el pool de `1 CPU` y `4096 MB` se comparte de forma segura bajo exclusión mutua, garantizando que `request()` sea atómico (si falta CPU o memoria, no descuenta parcialmente ninguno de los dos recursos).
- **Prevención de interbloqueos con Algoritmo del Banquero:** `ResourcePool::check_safe_state()` y `evaluate_banker_request()` simulan asignaciones sobre copias del estado (`BankerProcess`) antes de confirmar cambios reales, evitando estados inseguros sin contaminar el pool real si una solicitud es rechazada.
- **Admisión diferida por memoria:** además de `create_process()` (rechazo inmediato por conflicto de memoria), `admit_or_wait_process()` y `admit_waiting_memory_processes()` permiten encolar en `Waiting` procesos válidos (`<= 4096 MB`) cuando la RAM está temporalmente ocupada y promoverlos automáticamente a `Ready` en cuanto otro proceso libera memoria.
- **Semáforo contador idiomático (`Mutex<u32>` + `Condvar`):** en `src/ipc/semaphore.rs`, `Semaphore::wait()` emplea `Condvar::wait_while` para evitar despertares espurios y eliminar espera activa (*busy-waiting*).
- **Logger desacoplado con canal `mpsc`:** `ui::logger::Logger` recibe `Event` mediante `std::sync::mpsc::channel()`, de modo que el núcleo nunca se bloquea por E/S de terminal y tanto la CLI como la GUI consumen el mismo historial cronológico.
- **Separación entre biblioteca y binarios (`default-run`):** el núcleo y la capa IPC no dependen de crates externas; únicamente el binario adicional `src/bin/gui.rs` utiliza `eframe = "0.31"` para la interfaz gráfica nativa, manteniendo `cargo run` intacto para la CLI.

---

## Sección 4. Implementación

A continuación se presentan los fragmentos representativos de cada módulo extraídos directamente del código fuente real del repositorio (`https://github.com/UlisesDev-10/Simulador_Gestor_Proceso_SO`).

### 4.1 Operaciones sobre procesos (PCB) — `src/core/process.rs`

Define la estructura `Pcb`, el contador atómico de PID, el enum `ProcessState` y los métodos de control de estado (`transition`, `suspend`, `resume` y `execute_for`).

```rust
// src/core/process.rs — PCB y máquina de estados
static NEXT_PID: AtomicU32 = AtomicU32::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessState {
    New,
    Ready,
    Running,
    Waiting,
    Terminated,
}

#[derive(Debug, Clone)]
pub struct Pcb {
    pub pid: u32,
    pub name: String,
    pub state: ProcessState,
    pub priority: u8,           // 0 = mayor prioridad
    pub cpu_burst: u64,         // ráfaga total estimada en ms
    pub remaining_burst: u64,   // ráfaga restante por ejecutar en ms
    pub cpu_time_used: u64,     // tiempo acumulado de CPU en ms
    pub mem_mb: u32,            // memoria solicitada en MB
    pub allocated_cpu: u8,      // núcleos asignados actualmente
    pub allocated_mem_mb: u32,  // memoria asignada actualmente en MB
    pub max_cpu: u8,            // demanda máxima CPU (Banquero)
    pub max_mem_mb: u32,        // demanda máxima RAM (Banquero)
    pub exit_reason: Option<ExitReason>,
    pub created_at: Instant,
}

impl Pcb {
    pub fn new(name: &str, priority: u8, cpu_burst: u64, mem_mb: u32) -> Self {
        Self {
            pid: NEXT_PID.fetch_add(1, Ordering::SeqCst),
            name: name.to_string(),
            state: ProcessState::New,
            priority,
            cpu_burst,
            remaining_burst: cpu_burst,
            cpu_time_used: 0,
            mem_mb,
            allocated_cpu: 0,
            allocated_mem_mb: 0,
            max_cpu: 1,
            max_mem_mb: mem_mb,
            exit_reason: None,
            created_at: Instant::now(),
        }
    }

    /// Valida estrictamente las transiciones legales del diagrama de estados.
    pub fn transition(&mut self, next: ProcessState) -> Result<(), String> {
        use ProcessState::*;

        let legal = matches!(
            (&self.state, &next),
            (New, Ready)
                | (Ready, Running)
                | (Running, Ready)
                | (Running, Waiting)
                | (Running, Terminated)
                | (Waiting, Ready)
        );

        if legal {
            self.state = next;
            Ok(())
        } else {
            Err(format!("Transición ilegal: {:?} -> {:?}", self.state, next))
        }
    }
}
```

### 4.2 Asignación de recursos y Algoritmo del Banquero — `src/core/resource.rs`

Modela el pool limitado (`1 CPU`, `4096 MB` de memoria), valida disponibilidad de forma atómica y verifica secuencias seguras para prevenir interbloqueos.

```rust
// src/core/resource.rs — Pool de recursos y Algoritmo del Banquero
pub const DEFAULT_CPU_CORES: u8 = 1;
pub const DEFAULT_MEMORY_MB: u32 = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BankerProcess {
    pub pid: u32,
    pub allocated_cpu: u8,
    pub allocated_mem_mb: u32,
    pub max_cpu: u8,
    pub max_mem_mb: u32,
}

impl ResourcePool {
    /// Solicitud atómica: si falta CPU o RAM, devuelve error sin modificar el pool.
    pub fn request(&mut self, cpu: u8, mem_mb: u32) -> Result<(), String> {
        if self.cpu_cores_free < cpu {
            return Err(format!(
                "Conflicto de recursos: CPU no disponible (solicitado: {}, libre: {})",
                cpu, self.cpu_cores_free
            ));
        }
        if self.memory_free_mb < mem_mb {
            return Err(format!(
                "Conflicto de recursos: memoria insuficiente (solicitado: {} MB, libre: {} MB)",
                mem_mb, self.memory_free_mb
            ));
        }
        self.cpu_cores_free -= cpu;
        self.memory_free_mb -= mem_mb;
        Ok(())
    }

    /// Algoritmo de seguridad del Banquero: retorna la secuencia segura de PIDs
    /// o un error indicando los procesos que quedarían en riesgo de interbloqueo.
    pub fn check_safe_state(&self, processes: &[BankerProcess]) -> Result<Vec<u32>, String> {
        let mut work_cpu = self.cpu_cores_free;
        let mut work_mem = self.memory_free_mb;
        let mut finished = vec![false; processes.len()];
        let mut safe_sequence = Vec::with_capacity(processes.len());

        loop {
            let mut progressed = false;
            for (idx, proc_info) in processes.iter().enumerate() {
                if finished[idx] {
                    continue;
                }
                if proc_info.need_cpu() <= work_cpu && proc_info.need_mem_mb() <= work_mem {
                    work_cpu = work_cpu
                        .saturating_add(proc_info.allocated_cpu)
                        .min(self.total_cpu_cores);
                    work_mem = work_mem
                        .saturating_add(proc_info.allocated_mem_mb)
                        .min(self.total_memory_mb);
                    finished[idx] = true;
                    safe_sequence.push(proc_info.pid);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }

        if finished.iter().all(|&f| f) {
            Ok(safe_sequence)
        } else {
            let blocked: Vec<String> = processes
                .iter()
                .enumerate()
                .filter(|(i, _)| !finished[*i])
                .map(|(_, p)| format!("PID={}", p.pid))
                .collect();
            Err(format!(
                "Estado INSEGURO (riesgo de interbloqueo): no hay secuencia segura para [{}]",
                blocked.join(", ")
            ))
        }
    }
}
```

Complementariamente, en `src/core/mod.rs`, `Simulator::admit_or_wait_process()` encola en `Waiting` los procesos que exceden la RAM libre actual (siempre que no superen los `4096 MB` físicos), y `admit_waiting_memory_processes()` los transiciona automáticamente a `Ready` en cuanto otro proceso libera memoria.

### 4.3 Algoritmos de planificación — `src/core/scheduler.rs`

Implementa los cuatro algoritmos requeridos sobre `VecDeque<Pcb>`, incluyendo reordenamiento inmediato al cambiar la política en caliente.

```rust
// src/core/scheduler.rs — Planificador multi-algoritmo
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Algorithm {
    Fcfs,
    Sjf,
    RoundRobin { quantum: u64 },
    Priority,
}

pub struct Scheduler {
    pub algorithm: Algorithm,
    pub ready_queue: VecDeque<Pcb>,
}

impl Scheduler {
    pub fn set_algorithm(&mut self, algorithm: Algorithm) {
        self.algorithm = Self::normalize_algorithm(algorithm);
        self.reorder_ready_queue();
    }

    pub fn reorder_ready_queue(&mut self) {
        let mut items: Vec<Pcb> = self.ready_queue.drain(..).collect();
        match self.algorithm {
            Algorithm::Sjf => items.sort_by_key(|p| (p.remaining_burst, p.pid)),
            Algorithm::Priority => items.sort_by_key(|p| (p.priority, p.pid)),
            Algorithm::Fcfs | Algorithm::RoundRobin { .. } => {}
        }
        self.ready_queue = VecDeque::from(items);
    }

    /// Extrae el siguiente proceso según la política activa.
    pub fn next_process(&mut self) -> Option<Pcb> {
        match &self.algorithm {
            Algorithm::Fcfs | Algorithm::RoundRobin { .. } => self.ready_queue.pop_front(),
            Algorithm::Sjf => {
                let idx = self
                    .ready_queue
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, p)| p.remaining_burst)
                    .map(|(i, _)| i)?;
                self.ready_queue.remove(idx)
            }
            Algorithm::Priority => {
                let idx = self
                    .ready_queue
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, p)| p.priority)
                    .map(|(i, _)| i)?;
                self.ready_queue.remove(idx)
            }
        }
    }
}
```

### 4.4 Comunicación y sincronización — `src/ipc/channel.rs` y `src/ipc/semaphore.rs`

El módulo `ipc::channel` encapsula `std::sync::mpsc` con emisores clonables (`IpcSender`), mientras `ipc::semaphore` implementa un semáforo contador seguro entre hilos y la rutina demostrativa del problema productor-consumidor.

```rust
// src/ipc/channel.rs — Canal mpsc para mensajería entre procesos
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub from_pid: u32,
    pub to_pid: Option<u32>,
    pub payload: String,
}

pub struct IpcChannel {
    sender: Sender<Message>,
    receiver: Receiver<Message>,
}

impl IpcChannel {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self { sender, receiver }
    }

    pub fn sender(&self) -> IpcSender {
        IpcSender { sender: self.sender.clone() }
    }

    pub fn send(&self, msg: Message) -> Result<(), SendError<Message>> {
        self.sender.send(msg)
    }

    pub fn recv(&self) -> Result<Message, RecvError> {
        self.receiver.recv()
    }
}
```

```rust
// src/ipc/semaphore.rs — Semáforo contador sobre Arc<(Mutex<u32>, Condvar)>
#[derive(Clone)]
pub struct Semaphore {
    inner: Arc<(Mutex<u32>, Condvar)>,
}

impl Semaphore {
    pub fn new(initial: u32) -> Self {
        Self {
            inner: Arc::new((Mutex::new(initial), Condvar::new())),
        }
    }

    /// Decrementa (wait / P). Bloquea el hilo mientras el contador sea 0.
    pub fn wait(&self) {
        let (lock, cvar) = &*self.inner;
        let mut count = cvar
            .wait_while(lock.lock().unwrap(), |c| *c == 0)
            .unwrap();
        *count -= 1;
    }

    /// Incrementa (signal / V) y despierta a un hilo en espera.
    pub fn signal(&self) {
        let (lock, cvar) = &*self.inner;
        *lock.lock().unwrap() += 1;
        cvar.notify_one();
    }
}
```

### 4.5 Terminación de procesos — `src/core/process.rs` y `src/core/mod.rs`

`ExitReason` clasifica las cuatro causas de salida. Al terminar un proceso en `Simulator::terminate()` o al completar su ráfaga en `Simulator::step()`, se liberan inmediatamente CPU y RAM, se notifica al `Logger` y se intenta admitir a procesos que esperaban memoria.

```rust
// src/core/process.rs — Causas y validación de terminación
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Normal,
    Error(String),
    Deadlock,
    UserKill,
}

impl Pcb {
    pub fn terminate(&mut self, reason: ExitReason) -> Result<(), String> {
        if self.state == ProcessState::Terminated {
            return Err(format!("El proceso PID={} ya está terminado", self.pid));
        }

        match &reason {
            ExitReason::Normal => self.transition(ProcessState::Terminated)?,
            ExitReason::UserKill | ExitReason::Deadlock | ExitReason::Error(_) => {
                if self.state == ProcessState::Running {
                    self.transition(ProcessState::Terminated)?;
                } else {
                    self.state = ProcessState::Terminated;
                }
            }
        }

        self.exit_reason = Some(reason);
        Ok(())
    }
}
```

```rust
// src/core/mod.rs — Liberación de recursos y admisión de procesos en espera
let name = pcb.name.clone();
let cpu_released = pcb.allocated_cpu;
let mem_released = pcb.allocated_mem_mb;
self.release_pcb_resources(&mut pcb);
self.terminated.push(pcb);

self.logger.log_event(Some(pid), Some(&name), format!("Terminado -> {reason}"));
self.logger.log_event(
    Some(pid),
    Some(&name),
    format!("Recursos liberados: {cpu_released} CPU, {mem_released}MB"),
);
self.admit_waiting_memory_processes();
```

### 4.6 Interfaces de usuario y registro de eventos — `src/ui/cli.rs`, `src/ui/logger.rs` y `src/bin/gui.rs`

El simulador ofrece dos interfaces sobre el mismo `Simulator`:

1. **CLI interactiva (`src/ui/cli.rs`)**: parsea comandos `[0]–[9]` mediante `parse_command()` y permite crear procesos individuales o por lote (`create_process_batch`), listar tablas PCB/colas, suspender/reanudar, forzar terminación con causa, ejecutar la demostración del Banquero, correr productor-consumidor y consultar el log.
2. **Logger desacoplado (`src/ui/logger.rs`)**: recibe `Event` a través de `std::sync::mpsc`, drena bajo demanda con `flush()` y genera tablas cronológicas alineadas dinámicamente.
3. **GUI de escritorio nativa (`src/bin/gui.rs`)**: implementada con `eframe::App` en tema oscuro; incorpora generador aleatorio de `N` procesos respetando `4096 MB` (encolando el excedente en `Waiting`), control paso a paso (`Despachar a CPU` / `Ejecutar Turno`) y modo **`Ejecutar Auto`** que coordina automáticamente bloqueos simulados de E/S, verificaciones periódicas del Algoritmo del Banquero, mensajería `mpsc` y los hilos reales de productor-consumidor en una barra de telemetría en vivo.

```rust
// src/ui/cli.rs — Bucle principal del menú interactivo
pub fn run_menu(sim: &mut Simulator) {
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    print_menu(sim);

    loop {
        let Some(line) = read_input(&mut reader, "> ") else {
            println!("\nEntrada finalizada. Saliendo...");
            break;
        };
        if line.is_empty() { continue; }

        match parse_command(&line) {
            Some(CliCommand::CreateProcess)   => create_process_prompt(sim, &mut reader),
            Some(CliCommand::ListProcesses)   => list_processes(sim),
            Some(CliCommand::KillProcess)     => kill_process_prompt(sim, &mut reader),
            Some(CliCommand::Resources)       => resources_prompt(sim, &mut reader),
            Some(CliCommand::ShowLog)         => sim.logger.print_log(),
            Some(CliCommand::ChangeAlgorithm) => change_algorithm_prompt(sim, &mut reader),
            Some(CliCommand::SuspendResume)   => suspend_resume_prompt(sim, &mut reader),
            Some(CliCommand::DispatchOrStep)  => dispatch_or_step_prompt(sim, &mut reader),
            Some(CliCommand::IpcDemo)         => ipc_demo_prompt(sim, &mut reader),
            Some(CliCommand::Exit)            => { println!("Saliendo..."); break; }
            None => { println!("Opción no válida. Escribe un número del 0 al 9."); print_menu(sim); }
        }
    }
}
```

```rust
// src/bin/gui.rs — Ciclo de actualización de la GUI nativa (eframe / egui)
impl eframe::App for ProcessManagerApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.auto_run {
            if self.last_tick.elapsed() >= Duration::from_millis(self.tick_interval_ms) {
                self.last_tick = Instant::now();
                self.execute_one_step(true);
            }
            ctx.request_repaint_after(Duration::from_millis(80));
        }

        // Registra en Logger cuando los hilos IPC finalizan y repinta mientras siguen activos
        let ipc_running = {
            let mut st = self.ipc_state.lock().unwrap();
            if st.finished && !st.logged_completion {
                st.logged_completion = true;
                self.sim.logger.log_event(
                    None,
                    None,
                    format!(
                        "IPC Productor-Consumidor finalizado: {}/{} ítems (máx {}/{}) — Sin condición de carrera",
                        st.produced, st.consumed, st.max_occupancy, st.capacity
                    ),
                );
            }
            st.running
        };
        if ipc_running {
            ctx.request_repaint_after(Duration::from_millis(60));
        }

        self.render_top_bar(ctx);
        self.render_bottom_telemetry_bar(ctx);
        self.render_left_panel(ctx);
        self.render_right_pcb_panel(ctx);
        self.render_create_modal(ctx);
    }
}
```

---

## Sección 5. Demostración funcional

Las pruebas funcionales se ejecutaron sobre Windows con Rust estable (`rustc` / `cargo`) utilizando la aplicación de escritorio nativa (`cargo run --bin gui`), la interfaz CLI (`cargo run`), el ejemplo de sincronización (`cargo run --example productor_consumidor`), la suite de pruebas (`cargo test`) y el benchmark (`cargo bench`).

### 5.1 Arranque, creación de procesos por lote y control del límite de memoria (4096 MB)

Se inicia la interfaz gráfica nativa (`cargo run --bin gui`) con **Round Robin (`quantum = 4 ms`)** y se genera un lote aleatorio de `20` procesos mediante `+ Crear Proceso`. Como se observa en la **Captura 5.1**, los `7` procesos que caben dentro de los `4096 MB` físicos (`PID=1` a `PID=19`) pasan a la **Cola de Listos (`Ready`)** llenando exactamente `4096 MB / 4096 MB`, mientras los `13` procesos restantes quedan en la **Cola de Suspendidos / Esperando (`Waiting`, `espera RAM`)** aguardando liberación de memoria. Al probar una solicitud de `4500 MB`, `ResourcePool` detecta que excede la capacidad física del sistema, despliega la alerta roja en la barra superior y registra el rechazo en el `Logger`.

![Captura 5.1 — Creación por lote, cola de espera de RAM y conflicto de memoria](../capturas/Creación%20por%20lote.png)

*Captura 5.1 — Generación de 20 procesos aleatorios (7 en `Ready`, 13 en `Waiting` por RAM llena a `4096 MB`) y detección de conflicto ante una solicitud de `4500 MB`.*

### 5.2 Ejecución en Round Robin, bloqueos de E/S, Banquero e IPC en vivo

Al activar **`Ejecutar Auto`** en modo **Round Robin (`quantum = 4 ms`)**, el proceso `PID=1 (backup_1)` ocupa el núcleo de CPU (`1/1 núcleos`, estado **`Running`**) con `25 / 29 ms` restantes, mientras otros procesos ya consumieron quantums previos (como `PID=3 compilador_3` con `6 / 10 ms` y `PID=19 indexador_19` con `19 / 23 ms`). En el panel izquierdo el `Logger` evidencia un bloqueo E/S simulado para `PID=7 (net_daemon_7)` (`Running → Waiting`, liberando CPU), la verificación automática **`Banquero: SEGURO ([P1, P2, P3, P5, P4, P19, ...])`** y el envío de mensajes `mpsc` (`PID=19 → PID=9: "SYNC_OK: datos compartidos listos"`). En la barra inferior corre en vivo el **Productor-Consumidor** con el buffer lleno `3/3` (`[item_15] [item_16] [item_17]`, `empty=0/3`, `full=3/3`) y ambos productores en `ESPERA (buffer lleno)`.

![Captura 5.2 — Ejecución en Round Robin, estados del PCB, Banquero y Buffer IPC en vivo](../capturas/Ejecución%20en%20Round%20Robin.png)

*Captura 5.2 — Ejecución automática bajo Round Robin (`q = 4 ms`): proceso en `Running` (`1/1 CPU`), bloqueo E/S en `Waiting`, estado seguro del Banquero, canal `mpsc` y buffer IPC `3/3` en vivo.*

### 5.3 Cambio dinámico de algoritmo a SJF y admisión automática de procesos en espera

Al cambiar el algoritmo a **SJF (Shortest Job First)** durante la ejecución, el planificador reordena automáticamente la **Cola de Listos** en orden ascendente de ráfaga restante (`15 ms → 15 ms → 17 ms → 20 ms → 21 ms → 22 ms → 31 ms → 31 ms`) y despacha `PID=42 (audio_srv_19)` con la ráfaga más corta (`12 ms`). En la tabla principal se aprecian tres procesos ya finalizados en **`Terminated`** con causa **`Normal`** (`PID=28`, `PID=24` y `PID=25`) que liberaron `320 MB`, `960 MB` y `128 MB` respectivamente; en el `Logger` se confirma cómo `PID=42` recibió automáticamente `256 MB` de la RAM liberada y transitó de **`Waiting → Listo → Ejecutando (SJF)`**.

![Captura 5.3 — Cambio dinámico a SJF, terminación normal y liberación automática de RAM](../capturas/Cambio%20dinámico%20de%20algoritmo%20a%20SJF.png)

*Captura 5.3 — Reordenamiento automático de la cola bajo `SJF`, procesos en estado `Terminated (Normal)` con liberación de memoria y promoción automática `Waiting → Ready → Running`.*

### 5.4 Prevención de interbloqueos (Algoritmo del Banquero)

Desde la interfaz CLI (`cargo run -- --algo rr --quantum 4`, opción `[4] Recursos / Banquero` → `[5] Demostración automática del Algoritmo del Banquero`), se evalúa el estado de dos procesos con `2096 MB` libres (`PID=101`: `1000/3500 MB`, necesidad `2500 MB`; `PID=102`: `1000/2500 MB`, necesidad `1500 MB`). El algoritmo confirma el estado inicial seguro (`[102, 101]`), **bloquea** la solicitud de `+700 MB` de `PID=101` porque dejaría solo `1396 MB` libres y ningún proceso alcanzaría su máximo (riesgo de interbloqueo), y **aprueba** la solicitud equivalente de `PID=102` al mantener una secuencia segura válida (`[102, 101]`).

![Captura 5.4 — Demostración del Algoritmo del Banquero en CLI](../capturas/Algoritmo%20del%20Banquero.png)

*Captura 5.4 — Evaluación del Algoritmo del Banquero en terminal: bloqueo de solicitud insegura (`PID=101`) para prevenir interbloqueo y aprobación de solicitud segura (`PID=102`).*

### 5.5 Comunicación y sincronización (IPC) — Productor-Consumidor en consola

La ejecución del ejemplo `cargo run --example productor_consumidor` lanza dos hilos productores y un hilo consumidor sobre un buffer de capacidad `3` sincronizados con `Semaphore` (`empty` y `full`) y `Mutex`. En la **Captura 5.5** se observan las esperas controladas tanto por buffer vacío (`[PID=3 | Consumidor] ESPERA — buffer vacío`) como por buffer lleno (`[PID=1 | Productor-1] ESPERA — buffer lleno`, `[PID=2 | Productor-2] ESPERA — buffer lleno`), manteniendo en todo momento la invariante `0 <= buffer <= 3` sin condiciones de carrera.

![Captura 5.5 — Ejecución del ejemplo productor-consumidor en consola](../capturas/Demostración%20IPC%20Productor-Consumidor%20en%20consola.png)

*Captura 5.5 — Salida en consola de `cargo run --example productor_consumidor` con buffer acotado de capacidad `3` y sincronización mediante semáforos contadores.*

### 5.6 Validación automatizada (`cargo test`) y benchmark de planificación (`cargo bench`)

Finalmente, se valida la integridad funcional del simulador ejecutando la suite de pruebas (`cargo test`), que verifica las transiciones del PCB, comandos CLI, canales `mpsc`, semáforos, productor-consumidor, conflictos de memoria, admisión en espera de RAM, Algoritmo del Banquero y los cuatro algoritmos de planificación sin errores (**Capturas 5.6a**). Asimismo, `cargo bench` (**Captura 5.6b**) compara el tiempo de encolado y despacho de `1 000` procesos en perfil optimizado (`--release`), obteniendo `136.6 µs` para **Round Robin**, `348.1 µs` para **FCFS**, `568.4 µs` para **Priority** y `657 µs` para **SJF** (diferencia consistente con el costo `O(1)` de extracción frontal frente a la búsqueda lineal `O(n)` en SJF y Priority).

![Captura 5.6a — Ejecución de pruebas unitarias y de integración con cargo test](../capturas/Log%20cronológico%20y%20pruebas%20automatizadas.png)

*Captura 5.6a — Ejecución de `cargo test` verificando pruebas unitarias del PCB/CLI y pruebas concurrentes de `ipc_tests` (`0 failed`).*

![Captura 5.6b — Benchmark comparativo de los cuatro algoritmos con cargo bench](../capturas/pruebas%20automatizadas.png)

*Captura 5.6b — Resultados de `cargo bench` despachando `1 000` procesos en cada algoritmo (`FCFS`, `SJF`, `Round Robin` y `Priority`).*

---

## Sección 6. Conclusiones

### Conclusiones individuales

- **Alejo Rocher Ulises Alfredo:** `[COMPLETAR / AJUSTAR: redactar en tus propias palabras tu aprendizaje principal; sugerencia base:]` Implementar el núcleo del simulador y la integración de la interfaz gráfica nativa en Rust permitió comprobar de forma directa cómo interactúan la planificación de CPU, las colas de espera de memoria y las transiciones del PCB. El compilador de Rust y su verificación de propiedad obligaron a diseñar interfaces limpias entre `core`, `ipc` y `ui`, eliminando errores de memoria y condiciones de carrera antes de la ejecución.
- **Ramirez Garcia Daniel:** `[COMPLETAR / AJUSTAR: redactar en sus propias palabras su aprendizaje principal; sugerencia base:]` Desarrollar y probar los algoritmos de planificación, el Algoritmo del Banquero y la sincronización mediante semáforos (`Mutex` + `Condvar`) en el caso productor-consumidor facilitó comprender por qué un sistema operativo necesita controlar tanto la exclusión mutua como la seguridad de las asignaciones para evitar bloqueos permanentes e inanición.

### Dificultades encontradas

- **Coordinación concurrente en el productor-consumidor continuo:** al acoplar los hilos reales del buffer IPC al ciclo de vida del botón `Ejecutar Auto` en la GUI, fue necesario diseñar un cierre ordenado mediante banderas atómicas (`AtomicBool`) y señales de despertar en `Semaphore` para que el consumidor vaciara los elementos restantes sin quedar bloqueado esperando nuevos ítems.
- **Admisión diferida por memoria sin romper la detección de conflictos:** diferenciar entre solicitudes físicamente imposibles (`> 4096 MB`, que deben rechazarse con error de conflicto) y solicitudes temporalmente sin espacio libre (que deben permanecer en `Waiting` y pasar a `Ready` al liberarse RAM) requirió separar claramente `create_process()` de `admit_or_wait_process()` y enlazar `admit_waiting_memory_processes()` en cada liberación de memoria.
- **Visibilidad de estados en la ejecución paso a paso:** inicialmente un solo *tick* despachaba y devolvía el proceso a la cola de listos de forma instantánea; separar el despacho (`Ready → Running`) de la ejecución del turno permitió observar el uso real del núcleo de CPU (`1/1`) y probar suspensiones desde `Running`.

### Trabajo futuro

- **Soporte para arquitectura multiprocesador (SMP):** extender `Scheduler` y `Simulator` para gestionar múltiples núcleos de CPU activos simultáneamente (`running: Vec<Pcb>`) con balanceo de carga entre núcleos.
- **Gestión de memoria paginada y fragmentación:** incorporar tablas de páginas, marcos de memoria y políticas de reemplazo (FIFO, LRU) sobre los `4096 MB` simulados.
- **Métricas cuantitativas de planificación:** calcular y graficar automáticamente tiempo de espera promedio (*waiting time*), tiempo de retorno (*turnaround time*) y tiempo de respuesta para comparar empíricamente FCFS, SJF, Round Robin y Prioridades sobre una misma carga de trabajo.
- **Persistencia de escenarios y exportación de logs:** permitir importar/exportar lotes de procesos y guardar el historial cronológico del `Logger` en archivos `.csv` o `.txt` para análisis posterior.

---

## Sección 7. Referencias

- [1] Silberschatz, A., Galvin, P. B. y Gagne, G. (2018). *Operating System Concepts* (10.ª ed.). John Wiley & Sons.
- [2] Tanenbaum, A. S. y Bos, H. (2015). *Modern Operating Systems* (4.ª ed.). Pearson.
- [3] Klabnik, S. y Nichols, C. (2023). *The Rust Programming Language* (2.ª ed.). No Starch Press. Disponible en: https://doc.rust-lang.org/book/
- [4] The Rust Project Developers. (2025). *Module `std::sync` (`Arc`, `Mutex`, `Condvar`, `mpsc`, `atomic`) — Rust Standard Library Documentation*. Disponible en: https://doc.rust-lang.org/std/sync/
- [5] Downey, A. B. (2016). *The Little Book of Semaphores* (2.ª ed.). Green Tea Press. Disponible en: https://greenteapress.com/semaphores/
- [6] Ernerfeldt, E. et al. (2025). *`eframe` / `egui`: Immediate mode GUI framework for Rust (v0.31)*. Disponible en: https://docs.rs/eframe/0.31/
