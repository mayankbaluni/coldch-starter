use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Debug)]
struct CommandJob {
    job_id: String,
    device_id: String,
    kind: String,
}

fn main() {
    // In real life, consume Kafka topic commands.jobs.
    // Here we just simulate reading one job from stdin.
    println!("dcx-worker-rs started (demo). Feed a JSON CommandJob on stdin.");
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    let job: CommandJob = serde_json::from_str(&input.trim()).unwrap();
    println!("Processing job: {:?}", job);
    // simulate generating a DCX file and uploading to object storage
    println!("Generated DCX file for device {}", job.device_id);
}
