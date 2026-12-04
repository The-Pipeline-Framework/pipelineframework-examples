module org.pipelineframework.examples.ragproof
app "RAG Composition Proof" via local on compute

bind <tpf.embedding.EmbeddingRequest> = java org.pipelineframework.connector.embedding.EmbeddingRequest
bind <tpf.embedding.EmbeddingResult> = java org.pipelineframework.connector.embedding.EmbeddingResult
bind <tpf.vector.VectorUpsertRequest> = java org.pipelineframework.connector.vector.VectorUpsertRequest
bind <tpf.vector.VectorUpsertResult> = java org.pipelineframework.connector.vector.VectorUpsertResult
bind <tpf.vector.VectorSearchRequest> = java org.pipelineframework.connector.vector.VectorSearchRequest
bind <tpf.vector.VectorSearchResult> = java org.pipelineframework.connector.vector.VectorSearchResult

java org.pipelineframework.examples.ragproof
  bind ChunkDocumentService
  bind ChunkEmbeddingRequestService
  bind VectorUpsertRequestService
  bind VectorUpsertCommandIdGenerator
  bind IndexReceiptService
  bind QuestionEmbeddingRequestService
  bind VectorSearchRequestService
  bind RetrievedContextService

connector embedder = proof.embedding@1 (model = "proof-token-hash-v1", dimensions = 8)
connector vectors = proof.vector@1 (dimensions = 8)
connector answer-model = proof.rag.llm@1 (model = "proof-answer-v1")

java org.pipelineframework.examples.ragproof.domain
  record Document
    documentId: string
    text: string
  record Chunk
    chunkId: string
    content: string
  record Question
    questionId: string
    text: string
  record IndexReceipt
    documentId: string
    chunks: int32
  record RetrievedContext
    questionId: string
    question: string
    passages: list<string>
  record Answer
    questionId: string
    text: string

pipeline of IndexReceipt: index
  chunk Document using ChunkDocumentService as "Chunk document"
  prepare Chunk* using ChunkEmbeddingRequestService as "Prepare chunk embedding"
  query EmbeddingRequest* using embedder.embed@1 (capture = [itemId, text]) as "Embed chunk"
  prepare EmbeddingResult* using VectorUpsertRequestService as "Prepare vector upsert"
  command VectorUpsertRequest* using vectors.upsert@1 (
    id = VectorUpsertCommandIdGenerator,
    duplicates = return_recorded,
    config = ()
  ) as "Upsert vector"
  summarize VectorUpsertResult* using IndexReceiptService as "Summarize index"

pipeline of Answer: retrieve
  prepare Question using QuestionEmbeddingRequestService as "Prepare question embedding"
  query EmbeddingRequest using embedder.embed@1 (capture = [itemId, text]) as "Embed question"
  prepare EmbeddingResult using VectorSearchRequestService as "Prepare vector search"
  query VectorSearchRequest using vectors.search@1 (capture = [queryId, queryText, values, limit]) as "Search vectors"
  build VectorSearchResult using RetrievedContextService as "Build retrieved context"
  query RetrievedContext using answer-model.decide@1 (
    capture = [questionId, question, passages],
    config = (instructions = "Answer from the supplied retrieved passages.")
  ) as "Answer question"

pipeline of IndexReceipt: main
  pipeline Document using index as "Call index"
