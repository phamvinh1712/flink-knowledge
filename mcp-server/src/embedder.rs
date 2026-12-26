use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::{Context, Result, bail};
use fastembed::{EmbeddingModel, TextEmbedding, TextInitOptions};

pub trait Embedder: Send + Sync {
    fn dim(&self) -> usize;
    fn embed_passages(&self, texts: &[String]) -> Result<Vec<Vec<f32>>>;
    fn embed_query(&self, query: &str) -> Result<Vec<f32>>;
}

pub struct FastEmbedder {
    model: Mutex<TextEmbedding>,
    dim: usize,
}

impl FastEmbedder {
    pub fn new(cache_dir: Option<PathBuf>) -> Result<Self> {
        let mut opts = TextInitOptions::new(EmbeddingModel::BGESmallENV15)
            .with_show_download_progress(false);
        if let Some(dir) = cache_dir {
            opts = opts.with_cache_dir(dir);
        }

        let model = TextEmbedding::try_new(opts)
            .context("failed to initialize fastembed BGESmallENV15 model")?;

        Ok(Self {
            model: Mutex::new(model),
            dim: 384,
        })
    }
}

impl Embedder for FastEmbedder {
    fn dim(&self) -> usize {
        self.dim
    }

    fn embed_passages(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let mut guard = self
            .model
            .lock()
            .map_err(|_| anyhow::anyhow!("embedder mutex poisoned"))?;
        guard
            .embed(texts.to_vec(), None)
            .context("fastembed passage embedding failed")
    }

    fn embed_query(&self, query: &str) -> Result<Vec<f32>> {
        // BGE v1.5 recommends a short query prefix for retrieval.
        let prefixed = format!(
            "Represent this sentence for searching relevant passages: {}",
            query
        );
        let mut guard = self
            .model
            .lock()
            .map_err(|_| anyhow::anyhow!("embedder mutex poisoned"))?;
        let mut out = guard
            .embed(vec![prefixed], None)
            .context("fastembed query embedding failed")?;
        let Some(vec) = out.pop() else {
            bail!("fastembed returned empty embedding vector");
        };
        Ok(vec)
    }
}

#[cfg(test)]
pub struct HashTestEmbedder {
    dim: usize,
}

#[cfg(test)]
impl HashTestEmbedder {
    pub fn new(dim: usize) -> Self {
        Self { dim }
    }

    fn encode(&self, text: &str) -> Vec<f32> {
        let mut vec = vec![0.0f32; self.dim];
        for token in text.to_lowercase().split(|c: char| !c.is_alphanumeric()) {
            if token.is_empty() {
                continue;
            }
            let mut h = 2166136261u32;
            for b in token.as_bytes() {
                h ^= *b as u32;
                h = h.wrapping_mul(16777619);
            }
            let idx = (h as usize) % self.dim;
            vec[idx] += 1.0;
        }
        let norm: f32 = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0.0 {
            for v in &mut vec {
                *v /= norm;
            }
        } else if self.dim > 0 {
            vec[0] = 1.0;
        }
        vec
    }
}

#[cfg(test)]
impl Embedder for HashTestEmbedder {
    fn dim(&self) -> usize {
        self.dim
    }

    fn embed_passages(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| self.encode(t)).collect())
    }

    fn embed_query(&self, query: &str) -> Result<Vec<f32>> {
        Ok(self.encode(query))
    }
}
