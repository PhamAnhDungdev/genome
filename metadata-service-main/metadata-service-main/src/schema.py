from typing import List, Optional, Union, Literal, Dict, Any
from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool", "function"]
    content: Optional[Union[str, None]] = None
    name: Optional[str] = None
    tool_call_id: Optional[str] = None
    function_call: Optional[Dict[str, Any]] = None  # optional legacy format


class AudioParams(BaseModel):
    voice: Optional[str] = None
    model: Optional[str] = None
    speed: Optional[float] = None


class ToolFunction(BaseModel):
    name: str
    description: Optional[str] = None
    parameters: Optional[Dict[str, Any]] = None


class ToolItem(BaseModel):
    type: Literal["function"]
    function: ToolFunction


class ToolChoiceFunction(BaseModel):
    type: Literal["function"]
    function: Dict[str, str]  # e.g. {"name": "my_function"}


class ResponseFormatJSONSchema(BaseModel):
    type: Literal["json_schema"]
    json_schema: Dict[str, Any]


class ResponseFormatJSONObject(BaseModel):
    type: Literal["json_object"]


class WebSearchOptions(BaseModel):
    tool_id: Optional[str] = None
    query: Optional[str] = None


class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[ChatMessage]
    
    audio: Optional[Union[AudioParams, None]] = None
    frequency_penalty: Optional[float] = Field(default=0, ge=-2.0, le=2.0)
    presence_penalty: Optional[float] = Field(default=0, ge=-2.0, le=2.0)
    
    temperature: Optional[float] = Field(default=1, ge=0, le=2)
    top_p: Optional[float] = Field(default=1, ge=0, le=1)
    n: Optional[int] = Field(default=1, ge=1)
    stream: Optional[bool] = False
    stream_options: Optional[Dict[str, Any]] = None

    tools: Optional[List[ToolItem]] = None
    tool_choice: Optional[Union[str, ToolChoiceFunction]] = None
    
    logit_bias: Optional[Dict[str, int]] = None
    logprobs: Optional[bool] = None
    top_logprobs: Optional[int] = Field(default=None, ge=0, le=20)

    stop: Optional[Union[str, List[str]]] = None
    max_completion_tokens: Optional[int] = None
    seed: Optional[int] = None
    modalities: Optional[List[str]] = None
    reasoning_effort: Optional[Literal["minimal", "low", "medium", "high"]] = "medium"
    verbosity: Optional[Literal["low", "medium", "high"]] = "medium"

    service_tier: Optional[Literal["auto", "default", "flex", "priority"]] = "auto"
    store: Optional[bool] = False
    metadata: Optional[Dict[str, str]] = None
    prompt_cache_key: Optional[str] = None
    safety_identifier: Optional[str] = None

    response_format: Optional[Union[ResponseFormatJSONSchema, ResponseFormatJSONObject]] = None
    web_search_options: Optional[WebSearchOptions] = None

    # Deprecated
    max_tokens: Optional[int] = None
    functions: Optional[List[ToolFunction]] = None
    function_call: Optional[Union[str, Dict[str, str]]] = None
    parallel_tool_calls: Optional[bool] = True


class ChatCompletionMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool", "function"]
    content: Optional[str] = None
    tool_call_id: Optional[str] = None
    function_call: Optional[Dict[str, Any]] = None  # if function/tool is used


class ToolCall(BaseModel):
    id: str
    type: str
    function: Dict[str, Any]


class ChatChoice(BaseModel):
    index: int
    message: ChatCompletionMessage
    finish_reason: Optional[str] = None
    logprobs: Optional[Dict[str, Any]] = None
    tool_calls: Optional[List[ToolCall]] = None  # Optional if tools were used


class UsageInfo(BaseModel):
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


class ChatCompletionResponse(BaseModel):
    id: str
    object: Literal["chat.completion"]
    created: int
    model: str
    choices: List[ChatChoice]
    usage: Optional[UsageInfo] = None
    service_tier: Optional[Literal["auto", "default", "flex", "priority"]] = None
    system_fingerprint: Optional[str] = None