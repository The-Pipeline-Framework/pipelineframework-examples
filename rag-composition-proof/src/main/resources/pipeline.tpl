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
  chunk Document
  prepare Chunk* using ChunkEmbeddingRequestService
  query EmbeddingRequest* using embedder.embed@1 (capture = [itemId, text])
  prepare EmbeddingResult* using VectorUpsertRequestService
  command VectorUpsertRequest* using vectors.upsert@1 (
    id = VectorUpsertCommandIdGenerator,
    duplicates = return_recorded,
    config = ()
  )
  summarize VectorUpsertResult* using IndexReceiptService

pipeline of Answer: retrieve
  prepare Question using QuestionEmbeddingRequestService
  query EmbeddingRequest using embedder.embed@1 (capture = [itemId, text])
  prepare EmbeddingResult using VectorSearchRequestService
  query VectorSearchRequest using vectors.search@1 (capture = [queryId, queryText, values, limit])
  build VectorSearchResult using RetrievedContextService
  query RetrievedContext using answer-model.decide@1 (
    capture = [questionId, question, passages],
    config = (instructions = "Answer from the supplied retrieved passages.")
  )

pipeline of IndexReceipt: main
  pipeline Document using index
