use chrono::{DateTime, Local, Utc};
use colored::*;
use serde::Deserialize;
use std::env;
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Проект GitLab (упрощённая модель)
#[derive(Deserialize, Debug)]
#[allow(dead_code)]
struct Project {
    id: u64,
    name: String,
    #[serde(rename = "path_with_namespace")]
    path_with_namespace: String,
}

/// Pipeline GitLab (упрощённая модель)
#[derive(Deserialize, Debug)]
#[allow(dead_code)]
struct Pipeline {
    id: u64,
    #[serde(rename = "ref")]
    ref_name: String,
    status: String,
    #[serde(rename = "web_url")]
    web_url: String,
    #[serde(rename = "created_at")]
    created_at: String,
    #[serde(rename = "updated_at")]
    updated_at: DateTime<Utc>,
}

/// Клиент для работы с GitLab API
struct GitLabClient {
    host: String,
    token: String,
    client: reqwest::Client,
}

impl GitLabClient {
    fn new(host: String, token: String) -> Self {
        Self {
            host,
            token,
            client: reqwest::Client::new(),
        }
    }

    /// Возвращает базовый URL API
    fn api_base(&self) -> String {
        format!("https://{}/api/v4", self.host)
    }

    /// Выполняет GET-запрос к API и десериализует ответ
    async fn get<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T, String> {
        let url = format!("{}{}", self.api_base(), path);
        let resp = self
            .client
            .get(&url)
            .header("PRIVATE-TOKEN", &self.token)
            .send()
            .await
            .map_err(|e| format!("Ошибка запроса {}: {}", url, e))?;

        if !resp.status().is_success() {
            return Err(format!(
                "Ошибка {} при запросе {}: {}",
                resp.status().as_u16(),
                url,
                resp.text().await.unwrap_or_default()
            ));
        }

        resp.json::<T>()
            .await
            .map_err(|e| format!("Ошибка десериализации {}: {}", url, e))
    }

    /// Получить список всех проектов
    async fn get_all_projects(&self) -> Result<Vec<Project>, String> {
        let mut all_projects = Vec::new();
        let mut page = 1u32;
        loop {
            let path = format!("/projects?per_page=100&page={}&membership=true", page);
            let projects: Vec<Project> = self.get(&path).await?;
            if projects.is_empty() {
                break;
            }
            all_projects.extend(projects);
            page += 1;
        }
        Ok(all_projects)
    }

    /// Получить последний pipeline для проекта (если есть)
    async fn get_latest_pipeline(&self, project_id: u64) -> Result<Option<Pipeline>, String> {
        let path = format!(
            "/projects/{}/pipelines?per_page=1&order_by=id&sort=desc",
            project_id
        );
        let pipelines: Vec<Pipeline> = self.get(&path).await?;
        Ok(pipelines.into_iter().next())
    }
}

/// Разукрашивает статус pipeline в зависимости от значения
fn colorize_status(status: &str) -> ColoredString {
    match status {
        "success" | "passed" => status.green().bold(),
        "failed" => status.red().bold(),
        "running" | "pending" => status.yellow().bold(),
        "canceled" | "cancelled" | "skipped" => status.dimmed(),
        _ => status.white().bold(),
    }
}

/// Форматирует дату в dd/mm/yyyy hh:MM:ss
fn format_date(dt: &DateTime<Utc>) -> String {
    dt.with_timezone(&Local)
        .format("%d/%m/%Y %H:%M:%S")
        .to_string()
}

#[tokio::main]
async fn main() {
    // Загружаем переменные из .env
    // 1. Сначала ищем рядом с исполняемым файлом
    // 2. Если не найден — ищем в текущей директории и выше
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_default();
    let env_path = exe_dir.join(".env");
    if env_path.exists() {
        dotenvy::from_path(&env_path).ok();
    } else {
        dotenvy::dotenv().ok();
    }

    let host = env::var("GITLAB_HOST").unwrap_or_else(|_| {
        eprintln!("{}", "Не задана переменная GITLAB_HOST в .env".red());
        std::process::exit(1);
    });

    let token = env::var("GITLAB_TOKEN").unwrap_or_else(|_| {
        eprintln!("{}", "Не задана переменная GITLAB_TOKEN в .env".red());
        std::process::exit(1);
    });

    let client = Arc::new(GitLabClient::new(host, token));

    let max_threads: usize = env::var("GITLAB_MAX_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);

    // Этап 1: получаем все проекты
    println!("{}", "=== Получение списка проектов ===".cyan().bold());
    let projects = match client.get_all_projects().await {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{} {}", "Ошибка получения проектов:".red(), e);
            std::process::exit(1);
        }
    };

    println!(
        "{} Найдено проектов: {}\n",
        "→".green(),
        projects.len()
    );

    // Этап 2: по каждому проекту получаем последний pipeline (параллельно)
    println!(
        "{}",
        "=== Состояние последних пайплайнов ===".cyan().bold()
    );

    let semaphore = Arc::new(Semaphore::new(max_threads));
    let mut handles = Vec::new();

    for project in projects {
        let client = Arc::clone(&client);
        let semaphore = Arc::clone(&semaphore);

        let handle = tokio::spawn(async move {
            let _permit = semaphore.acquire().await;
            match client.get_latest_pipeline(project.id).await {
                Ok(Some(pipeline)) => Some((
                    project.path_with_namespace,
                    pipeline.ref_name,
                    pipeline.status,
                    format_date(&pipeline.updated_at),
                    pipeline.web_url,
                )),
                Ok(None) => None,
                Err(e) => Some((
                    project.path_with_namespace,
                    String::new(),
                    format!("ошибка: {}", e),
                    String::new(),
                    String::new(),
                )),
            }
        });
        handles.push(handle);
    }

    // Собираем результаты и отбрасываем None (нет пайплайнов)
    let mut results: Vec<(String, String, String, String, String)> = Vec::new();
    for handle in handles {
        if let Ok(Some(data)) = handle.await {
            results.push(data);
        }
    }

    // Вычисляем максимальные ширины колонок name, ref и status
    let max_name_width = results
        .iter()
        .map(|(n, _, _, _, _)| n.len())
        .max()
        .unwrap_or(0);
    let max_ref_width = results
        .iter()
        .map(|(_, r, _, _, _)| r.len())
        .max()
        .unwrap_or(0);
    let max_status_width = results
        .iter()
        .map(|(_, _, s, _, _)| s.len())
        .max()
        .unwrap_or(0);

    // Выводим с выравниванием
    for (name, ref_name, status, date, url) in &results {
        if status.starts_with("ошибка") {
            let pad_name = " ".repeat(max_name_width.saturating_sub(name.len()));
            println!("  {}{} — {}", name.white(), pad_name, status.red());
        } else {
            let pad_name = " ".repeat(max_name_width.saturating_sub(name.len()));
            let pad_ref = " ".repeat(max_ref_width.saturating_sub(ref_name.len()));
            let pad_status = " ".repeat(max_status_width.saturating_sub(status.len()));
            println!(
                "  {}{} — {} {} {} {} {}",
                name.white(),
                pad_name,
                ref_name.magenta(),
                pad_ref,
                colorize_status(status),
                pad_status,
                format!("{} [{}]", date, url).dimmed()
            );
        }
    }
}
