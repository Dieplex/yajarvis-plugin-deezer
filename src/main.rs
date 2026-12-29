//! Точка входа процесса плагина Deezer для YaJarvis (`api: 2`).
//!
//! ВАЖНО: `stdout` полностью занят бинарным RPC-протоколом — весь лог пишется только в `stderr`.

use deezer_core::plugin::DeezerPlugin;
use jarvis_plugin_sdk::process::serve_rpc;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    serve_rpc(|init, host| {
        tokio::spawn(deezer_core::net::follow(host.clone()));

        let (plugin, mut ended_rx) = DeezerPlugin::new(init, host);
        let player = plugin.player();

        tokio::spawn(async move {
            while let Some(generation) = ended_rx.recv().await {
                player.on_track_ended(generation).await;
            }
        });

        Ok(Box::new(plugin))
    })
    .await
}
