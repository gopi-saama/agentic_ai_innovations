import torch
from transformers import AutoTokenizer, AutoModel
import logging

class SentenceEmbedder:
    """Encapsulates the sentence embedding model and logic."""
    def __init__(self, model_name="microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext", max_seq_length=512, device="cuda" if torch.cuda.is_available() else "cpu"):
        """
        Initializes the SentenceEmbedder with a pre-trained model.

        Args:
            model_name (str): The name of the pre-trained model from Hugging Face.
            max_seq_length (int): The maximum sequence length for the model.
            device (str): Device to run the model on ("cuda" or "cpu").
        """
        try:
            self.tokenizer = AutoTokenizer.from_pretrained(model_name)
            self.model = AutoModel.from_pretrained(model_name).to(device)
            self.model.eval()  # Set to evaluation mode
            self.max_seq_length = max_seq_length
            self.device = device
            logging.info(f"Sentence embedder initialized with model: {model_name} on device: {device}")
        except Exception as e:
            logging.error(f"Failed to initialize SentenceEmbedder: {e}")
            raise

    def encode(self, text):
        """
        Encodes a single text into an embedding.
        Handles long texts by splitting into chunks and averaging embeddings.

        Args:
            text (str): The text to encode.

        Returns:
            list: A list of floats representing the embedding.
        """
        if not text or not isinstance(text, str):
            return None

        tokens = self.tokenizer.tokenize(text)
        token_length = len(tokens)

        if token_length <= self.max_seq_length - 2:
            inputs = self.tokenizer(text, padding=True, truncation=True, return_tensors="pt", max_length=self.max_seq_length)
            inputs = {k: v.to(self.device) for k, v in inputs.items()}
            with torch.no_grad():
                outputs = self.model(**inputs)
            embedding = outputs.last_hidden_state[:, 0, :].squeeze().tolist()
        else:
            # Handle long text by splitting and averaging
            chunk_size = self.max_seq_length - 2
            overlap = chunk_size // 4  # 25% overlap
            # overlap = int(chunk_size * 0.1)  # 10% overlap

            chunk_embeddings = []
            for i in range(0, token_length, chunk_size - overlap):
                chunk_tokens = tokens[i:i + chunk_size]
                chunk_text = self.tokenizer.convert_tokens_to_string(chunk_tokens)
                inputs = self.tokenizer(chunk_text, padding='max_length', truncation=True, return_tensors="pt", max_length=self.max_seq_length)
                inputs = {k: v.to(self.device) for k, v in inputs.items()}
                
                with torch.no_grad():
                    outputs = self.model(**inputs)
                
                chunk_embedding = outputs.last_hidden_state[:, 0, :].squeeze()
                chunk_embeddings.append(chunk_embedding)
            
            if not chunk_embeddings:
                return None

            averaged_embedding = torch.mean(torch.stack(chunk_embeddings), dim=0)
            embedding = averaged_embedding.tolist()

        return embedding
