import requests
import json
import uuid
import base64
from typing import List, Dict, Any


class ClovaStudioClient:
    """
    ClovaX API Client for Python
    Supports Image Analysis and Chatbot Text Analysis
    """

    def __init__(self, api_key: str, endpoint: str):
        self.api_key = api_key
        self.endpoint = endpoint

    def _generate_request_id(self) -> str:
        """Generate unique request ID"""
        return str(uuid.uuid4()).replace('-', '')

    def _get_headers(self) -> Dict[str, str]:
        """Get request headers"""
        return {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.api_key}",
            "X-NCP-CLOVASTUDIO-REQUEST-ID": self._generate_request_id(),
        }

    def chat_completion(
        self, messages: List[Dict[str, Any]], **kwargs
    ) -> Dict[str, Any]:
        """
        Basic chat completion with ClovaX

        Args:
            messages: List of message objects
            **kwargs: Additional parameters (temperature, topP, maxTokens, etc.)
        """

        # Default parameters
        request_data = {
            "messages": messages,
            "temperature": kwargs.get("temperature", 0.7),
            "topP": kwargs.get("topP", 0.8),
            "repetitionPenalty": kwargs.get("repetitionPenalty", 1.2),
            "includeAiFilters": kwargs.get("includeAiFilters", True),
            "maxTokens": kwargs.get("maxTokens", 1000),
        }

        # Add other optional parameters
        for param in ["topK", "stop", "seed"]:
            if param in kwargs:
                request_data[param] = kwargs[param]

        try:
            response = requests.post(
                self.endpoint,
                headers=self._get_headers(),
                json=request_data,
                timeout=30,
            )

            if not response.ok:
                raise Exception(f"API Error: {response.status_code} - {response.text}")

            result = response.json()

            # Print full JSON response for debugging
            # print("=== FULL API RESPONSE ===")
            # print(json.dumps(result, indent=2, ensure_ascii=False))
            # print("=========================\n")

            # Check for API-level errors
            if result.get("status", {}).get("code") != "20000":
                raise Exception(f"ClovaX Error: {result.get('status', {})}")

            return result

        except Exception as e:
            raise Exception(f"Failed to call ClovaX API: {str(e)}")


class ImageAnalyzer:
    """Image analysis functionality using ClovaX Vision API"""

    def __init__(self, clova_client: ClovaStudioClient, system: str, prompt: str = ""):
        self.clova_client = clova_client
        self.system = system
        self.prompt = prompt

        # Ensure we're using HCX-005 vision model
        if "HCX-005" not in self.clova_client.endpoint:
            self.clova_client.endpoint = self.clova_client.endpoint.replace(
                "HCX-003", "HCX-005"
            ).replace("HCX-DASH-001", "HCX-005")

    def analyze_image_from_url(self, image_url: str) -> Dict[str, Any]:
        """
        Analyze image from URL and extract labels, names, tags

        Args:
            image_url: URL of the image to analyze
        Returns:
            Dictionary containing labels, names, and tags
        """
        # System message
        system_message = {
            "role": "system",
            "content": [
                {
                    "type": "text",
                    "text": self.system,
                }
            ],
        }

        # User message with image
        user_message = {
            "role": "user",
            "content": [
                {"type": "image_url", "imageUrl": {"url": image_url}, "dataUri": None},
                {
                    "type": "text",
                    "text": self.prompt,
                },
            ],
        }

        messages = [system_message, user_message]

        try:
            response = self.clova_client.chat_completion(
                messages,
                topP=0.8,
                topK=0,
                maxTokens=1000,
                temperature=0.3,
                repetitionPenalty=1.1,
                stop=[],
            )

            assistant_message = response["result"]["message"]

            # Extract text content
            content = ""
            if isinstance(assistant_message["content"], str):
                content = assistant_message["content"]
            elif isinstance(assistant_message["content"], list):
                text_parts = [
                    part["text"]
                    for part in assistant_message["content"]
                    if part.get("type") == "text" and part.get("text")
                ]
                content = "\n".join(text_parts)

            # Try to parse JSON response
            try:
                # Extract JSON from markdown code blocks if present
                if "```json" in content:
                    json_start = content.find("```json") + 7
                    json_end = content.find("```", json_start)
                    content = content[json_start:json_end].strip()
                elif "```" in content:
                    json_start = content.find("```") + 3
                    json_end = content.find("```", json_start)
                    content = content[json_start:json_end].strip()

                result = json.loads(content)
                return result
            except json.JSONDecodeError:
                # If JSON parsing fails, return raw content
                return {
                    "error": "Failed to parse JSON from response",
                    "raw_response": content,
                }

        except Exception as e:
            return {"error": f"Error analyzing image: {str(e)}"}


class ChatbotTextAnalyzer:
    """Chatbot text analysis functionality using ClovaX"""

    def __init__(self, clova_client: ClovaStudioClient, system, prompt: str = ""):
        self.clova_client = clova_client
        self.system = system
        self.prompt = prompt

    def analyze_text(self, text: str) -> Dict[str, Any]:
        """
        Analyze customer text for sentiment, summary, recommended actions, and draft apology email

        Args:
            text: Customer complaint or feedback text

        Returns:
            Dictionary containing sentiment, summary, recommended_actions, and apology_email
        """

        # System message
        system_message = {
            "role": "system",
            "content": self.system,
        }

        # User message
        user_message = {
            "role": "user",
            "content": f"{self.prompt}\n\nCustomer Feedback:\n{text}",
        }

        messages = [system_message, user_message]

        try:
            response = self.clova_client.chat_completion(
                messages,
                topP=0.8,
                maxTokens=1500,
                temperature=0.5,
                repetitionPenalty=1.1,
            )

            assistant_message = response["result"]["message"]
            content = assistant_message["content"]

            # Try to parse JSON response
            try:
                # Extract JSON from markdown code blocks if present
                if "```json" in content:
                    json_start = content.find("```json") + 7
                    json_end = content.find("```", json_start)
                    content = content[json_start:json_end].strip()
                elif "```" in content:
                    json_start = content.find("```") + 3
                    json_end = content.find("```", json_start)
                    content = content[json_start:json_end].strip()

                result = json.loads(content)
                return result
            except json.JSONDecodeError:
                # If JSON parsing fails, return raw content
                return {
                    "error": "Failed to parse JSON from response",
                    "raw_response": content,
                }

        except Exception as e:
            return {"error": f"Error analyzing text: {str(e)}"}
