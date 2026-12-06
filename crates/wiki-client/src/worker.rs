use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};

use anyhow::{Context, Result, bail};
use eframe::egui;

use crate::{
    api::{
        AstNode, ClientApi, DocumentPayload, DocumentSummary, SaveDocumentRequest,
        SaveDocumentResult,
    },
    assets::{AttachmentBatch, AttachmentInput, write_attachments},
};

#[derive(Clone, Default)]
pub enum Listing {
    #[default]
    All,
    Search(String),
    Tag(String),
}

pub enum Job {
    Connect,
    List(Listing),
    Open(String),
    Save {
        slug: Option<String>,
        request: SaveDocumentRequest,
    },
    Delete(String),
    Preview(String),
    Suggest {
        slug: Option<String>,
        title: String,
        content: String,
        tags: Vec<String>,
    },
    Download {
        url: String,
        target: PathBuf,
        cancel: Arc<AtomicBool>,
    },
    Attach {
        input: AttachmentInput,
        root: PathBuf,
    },
}

pub enum Output {
    Connected(Vec<DocumentSummary>),
    Documents {
        listing: Listing,
        entries: Vec<DocumentSummary>,
    },
    Opened(DocumentPayload),
    Saved(SaveDocumentResult),
    Deleted,
    Previewed(Vec<AstNode>),
    Suggested(Vec<String>),
    Downloaded(PathBuf),
    Attached(AttachmentBatch),
}

pub struct Worker {
    jobs: mpsc::SyncSender<(u16, Job)>,
    pub results: mpsc::Receiver<Result<Output>>,
}

impl Worker {
    pub fn new(context: &egui::Context) -> Result<Self> {
        let (jobs, queue) = mpsc::sync_channel::<(u16, Job)>(1);
        let (completed, results) = mpsc::sync_channel(1);
        let context = context.clone();
        std::thread::Builder::new()
            .name("wiki-client-requests".into())
            .spawn(move || {
                let mut client = None;
                while let Ok((port, job)) = queue.recv() {
                    let output = (|| -> Result<Output> {
                        if let Job::Attach { input, root } = job {
                            return Ok(Output::Attached(write_attachments(&root, input)?));
                        }
                        if client.as_ref().is_none_or(|(current, _)| *current != port) {
                            client = Some((port, ClientApi::new(port)?));
                        }
                        let (_, api) = client
                            .as_ref()
                            .context("PersonalWiki에 연결할 수 없습니다.")?;
                        process(api, job)
                    })();
                    if completed.send(output).is_err() {
                        break;
                    }
                    context.request_repaint();
                }
            })?;
        Ok(Self { jobs, results })
    }

    pub fn submit(&self, port: u16, job: Job) -> Result<()> {
        self.jobs
            .try_send((port, job))
            .map_err(|error| anyhow::anyhow!("요청을 시작하지 못했습니다. {error}"))
    }
}

fn process(api: &ClientApi, job: Job) -> Result<Output> {
    Ok(match job {
        Job::Connect => {
            api.check_server()?;
            Output::Connected(api.documents()?)
        }
        Job::List(listing) => {
            let entries = match &listing {
                Listing::All => api.documents()?,
                Listing::Search(query) => api.search(query)?,
                Listing::Tag(tag) => api.tag_documents(tag)?,
            };
            Output::Documents { listing, entries }
        }
        Job::Open(slug) => Output::Opened(api.document(&slug)?),
        Job::Save { slug, request } => Output::Saved(match slug {
            Some(slug) => api.update(&slug, &request)?,
            None => api.create(&request)?,
        }),
        Job::Delete(slug) => {
            api.delete(&slug)?;
            Output::Deleted
        }
        Job::Preview(content) => Output::Previewed(api.render(&content)?),
        Job::Suggest {
            slug,
            title,
            content,
            tags,
        } => Output::Suggested(api.tag_suggestions(&title, &content, slug.as_deref(), &tags)?),
        Job::Download {
            url,
            target,
            cancel,
        } => {
            download(api, &url, &target, &cancel)?;
            Output::Downloaded(target)
        }
        Job::Attach { .. } => bail!("첨부 작업의 저장 경로를 찾을 수 없습니다."),
    })
}

struct CancellableWriter<'a, W> {
    output: W,
    cancelled: &'a AtomicBool,
}

impl<W: Write> Write for CancellableWriter<'_, W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(io::Error::other("다운로드를 취소했습니다."));
        }
        self.output.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

fn download(api: &ClientApi, url: &str, target: &Path, cancel: &AtomicBool) -> Result<()> {
    let directory = target
        .parent()
        .filter(|directory| !directory.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(directory)
        .context("선택한 폴더에 임시 첨부 파일을 만들지 못했습니다.")?;
    api.download(
        url,
        &mut CancellableWriter {
            output: temporary.as_file_mut(),
            cancelled: cancel,
        },
    )?;
    temporary.as_file().sync_all()?;
    anyhow::ensure!(!cancel.load(Ordering::Relaxed), "다운로드를 취소했습니다.");
    temporary
        .persist(target)
        .context("다운로드한 첨부 파일을 저장하지 못했습니다.")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelled_transfer_stops_writing() {
        let cancel = AtomicBool::new(false);
        let mut writer = CancellableWriter {
            output: Vec::new(),
            cancelled: &cancel,
        };
        writer.write_all(b"original buffer").unwrap();
        cancel.store(true, Ordering::Relaxed);
        assert!(writer.write_all(b"extra").is_err());
        assert_eq!(writer.output, b"original buffer");
    }
}
