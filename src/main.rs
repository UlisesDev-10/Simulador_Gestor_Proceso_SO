use std::env;

use simulador_gestor_procesos::core::scheduler::Algorithm;
use simulador_gestor_procesos::ui::cli;
use simulador_gestor_procesos::Simulator;

fn parse_algorithm_from_args() -> Option<Algorithm> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut algo_flag: Option<String> = None;
    let mut quantum: u64 = 4;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--algo" | "-a" if i + 1 < args.len() => {
                algo_flag = Some(args[i + 1].to_lowercase());
                i += 2;
            }
            "--quantum" | "-q" if i + 1 < args.len() => {
                if let Ok(q) = args[i + 1].parse::<u64>() {
                    quantum = q.max(1);
                }
                i += 2;
            }
            _ => i += 1,
        }
    }

    match algo_flag.as_deref() {
        Some("fcfs") => Some(Algorithm::Fcfs),
        Some("sjf") => Some(Algorithm::Sjf),
        Some("rr") | Some("roundrobin") => Some(Algorithm::RoundRobin { quantum }),
        Some("priority") | Some("prioridad") => Some(Algorithm::Priority),
        _ => None,
    }
}

fn main() {
    let initial_algorithm =
        parse_algorithm_from_args().unwrap_or_else(cli::select_initial_algorithm);
    let mut simulator = Simulator::new(initial_algorithm);
    cli::run_menu(&mut simulator);
}
