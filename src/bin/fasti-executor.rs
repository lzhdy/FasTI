//! Standalone loopback execution worker. Read the deployment key from a private
//! binary stdin pipe, never from command line arguments or observation data.
use fasthi_loop::authority_contracts::ExecutionInstance;
use fasthi_loop::execution_authority::{ipc, ExecutionObserver};
use std::{io::Read, net::TcpListener, sync::Arc};

fn main() -> Result<(), String> {
    let mut key = [0u8; 32];
    std::io::stdin()
        .read_exact(&mut key)
        .map_err(|_| "需要通过私有管道提供执行服务密钥")?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(|e| e.to_string())?;
    let observer: Option<Arc<dyn ExecutionObserver>> = observer()?;
    let instance = instance()?;
    println!(
        "fasti-executor listening {}",
        listener.local_addr().map_err(|e| e.to_string())?
    );
    match instance {
        Some(instance) => ipc::serve_with_instance(listener, key, instance, observer),
        None => ipc::serve(listener, key, observer),
    }
}

fn instance() -> Result<Option<ExecutionInstance>, String> {
    let encoded = match std::env::var("FASTI_EXECUTION_INSTANCE") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(_) => return Err("执行实例配置无效".into()),
    };
    let instance: ExecutionInstance =
        serde_json::from_str(&encoded).map_err(|_| "执行实例配置无效".to_string())?;
    if instance.identity.is_empty() || instance.version.is_empty() || instance.generation == 0 {
        return Err("执行实例配置无效".into());
    }
    Ok(Some(instance))
}

fn observer() -> Result<Option<Arc<dyn ExecutionObserver>>, String> {
    let Ok(address) = std::env::var("FASTI_EXECUTION_OBSERVER") else {
        return Ok(None);
    };
    #[cfg(feature = "observability")]
    {
        use fasthi_loop::observability::Observation;
        let observation = Observation::connect(address, Default::default())
            .unwrap_or_else(Observation::unavailable);
        Ok(Some(Arc::new(
            observation.agent(format!("executor-{}", std::process::id())),
        )))
    }
    #[cfg(not(feature = "observability"))]
    {
        let _ = address;
        Err("观察出口需要 observability 特性".into())
    }
}
