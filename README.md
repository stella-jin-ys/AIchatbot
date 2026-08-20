# Kodexe AI Chatbot

An enterprise-oriented AI chatbot built with **.NET 9**, **Blazor**, and **Azure OpenAI**. The application combines conversational AI with retrieval-augmented generation (RAG), semantic search, function calling, and multi-source data ingestion so users can ask natural-language questions over business and document data.

![Kodexe AI Chatbot answering a product query](docs/images/kodexe-ai-chatbot.webp)

## Overview

The project explores how a production-style assistant can connect an LLM to heterogeneous enterprise information instead of relying only on model knowledge.

At startup, the application ingests configured data sources, generates embeddings with Azure OpenAI, stores searchable chunks in a local SQLite vector store, and exposes semantic search to the chat experience. The assistant can then invoke search as a tool while generating responses.

The current UI is implemented with Blazor interactive server components and supports streaming assistant responses, chat history reduction, search/tool execution, and follow-up suggestions.

## Key capabilities

- **Azure OpenAI chat** using `gpt-4o-mini`
- **Vector embeddings** using `text-embedding-3-small`
- **Retrieval-augmented generation (RAG)** over ingested enterprise data
- **Semantic search** backed by Semantic Kernel's SQLite vector-store connector
- **Function/tool invocation** through `Microsoft.Extensions.AI`
- **Streaming chat responses** in a Blazor Server UI
- **Elasticsearch ingestion** for structured business records
- **Azure Blob/File Storage ingestion** for documents and files
- Additional ingestion adapters for **Cosmos DB** and local **PDF/document sources**
- Document parsing support for formats including PDF and Office documents
- Content hashing/version tracking to avoid unnecessarily re-ingesting unchanged records

## Architecture

```text
Enterprise data sources
        |
        |  Elasticsearch / Azure Storage / Cosmos DB / documents
        v
  Ingestion adapters
        |
        v
    DataIngestor
        |
        |  chunk + embed
        v
Azure OpenAI Embeddings
        |
        v
SQLite vector store
        |
        v
  SemanticSearch tool
        |
        v
Azure OpenAI Chat Client
        |
        v
 Blazor chat interface
```

The application uses a common ingestion abstraction so different data sources can be transformed into searchable `IngestedDocument` and `IngestedChunk` records. Search results are supplied to the chat model through tool/function invocation rather than being manually concatenated into every request.

## Tech stack

| Area | Technologies |
| --- | --- |
| Application | .NET 9, ASP.NET Core, Blazor Interactive Server |
| AI | Azure OpenAI, Microsoft.Extensions.AI, Semantic Kernel |
| Models | `gpt-4o-mini`, `text-embedding-3-small` |
| Vector search | SQLite + Semantic Kernel SqliteVec connector |
| Data sources | Elasticsearch, Azure Storage, Cosmos DB, PDF/document sources |
| Document processing | PdfPig, Open XML SDK |
| Azure | Azure.Identity, Azure.Storage.Blobs, Azure.Storage.Files.Shares |

## Repository structure

```text
AIchatbot/
├── Components/                 # Blazor UI and chat components
├── Services/
│   ├── Ingestion/              # Data-source adapters and ingestion pipeline
│   ├── IngestedChunk.cs
│   ├── IngestedDocument.cs
│   └── SemanticSearch.cs
├── wwwroot/                    # Static web assets
├── Program.cs                  # Dependency injection, AI clients and startup ingestion
├── MyAIChatApp.csproj
└── README.md
```

## How the RAG flow works

1. A source adapter reads records or files from an enterprise data source.
2. `DataIngestor` identifies new or modified documents and creates searchable chunks.
3. Azure OpenAI generates vector embeddings for the chunks.
4. Chunks and document metadata are stored in a local SQLite vector database.
5. A user asks a question in the Blazor chat UI.
6. The model can invoke semantic search as a tool.
7. Relevant retrieved content is provided to the model so it can produce a grounded response.

## Getting started

### Prerequisites

You will need:

- [.NET 9 SDK](https://dotnet.microsoft.com/)
- An Azure OpenAI resource with deployments compatible with:
  - `gpt-4o-mini`
  - `text-embedding-3-small`
- Azure credentials available through `DefaultAzureCredential`
- Elasticsearch and Azure Storage access if you want to run the ingestion sources currently configured in `Program.cs`

For local Azure authentication, one option is:

```bash
az login
```

### Clone and restore

```bash
git clone https://github.com/stella-jin-ys/AIchatbot.git
cd AIchatbot
dotnet restore
```

### Configure secrets

Do not commit service credentials to the repository. The project has a .NET user-secrets ID configured, so local development values can be stored with `dotnet user-secrets`.

At minimum, the current startup configuration expects values similar to:

```bash
dotnet user-secrets set "AzureOpenAI:Endpoint" "https://YOUR-RESOURCE.openai.azure.com/"

dotnet user-secrets set "Elasticsearch:Url" "YOUR_ELASTICSEARCH_URL"
dotnet user-secrets set "Elasticsearch:Index" "YOUR_INDEX_PREFIX"
dotnet user-secrets set "Elasticsearch:Username" "YOUR_USERNAME"
dotnet user-secrets set "Elasticsearch:Password" "YOUR_PASSWORD"

dotnet user-secrets set "Azure:BlobStorage:ConnectionString" "YOUR_STORAGE_CONNECTION_STRING"
```

`DefaultAzureCredential` is used for Azure OpenAI authentication, so your local Azure identity must also have access to the configured Azure OpenAI resource.

### Run the application

```bash
dotnet run
```

The development profile is configured to expose the application locally, including HTTP on port `5000`.

## Current ingestion configuration

The codebase contains reusable ingestion adapters for multiple source types. In the current `Program.cs`, startup ingestion is wired to:

- three Elasticsearch indices derived from the configured index prefix:
  - `*-allcustomers`
  - `*-allorders`
  - `*-allproducts`
- an Azure Storage document source

The repository also includes source implementations for Cosmos DB and local/document ingestion. These are available for extension but are not all enabled in the startup pipeline at the same time.

Some source-specific values are currently defined directly in `Program.cs` for the development/demo setup. A production deployment should move those values into configuration and use environment-specific secret management.

## Security notes

- Keep API keys, passwords, connection strings, and service endpoints out of source control.
- Prefer Azure Managed Identity or other `DefaultAzureCredential`-compatible authentication where possible.
- Treat retrieved enterprise content as potentially sensitive and apply authorization before exposing the application to real users.
- Review source-specific ingestion filters before connecting the application to production datasets.

## Project status

This repository is a working prototype / portfolio project focused on the architecture of an enterprise RAG assistant. It demonstrates the core integration patterns rather than presenting a fully packaged SaaS product.

Areas that would be natural next steps for a production version include authentication and authorization, configurable ingestion jobs, persistent vector-store lifecycle management, automated tests, observability, and deployment infrastructure.

## Why I built it

The project was built to explore the full path from **enterprise data → ingestion → embeddings → semantic retrieval → LLM tool use → conversational UI** in a .NET/Azure environment. It demonstrates how an AI assistant can work with real application and business data rather than acting as a standalone chat interface.
