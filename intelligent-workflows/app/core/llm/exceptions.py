# -*- coding: utf-8 -*-
"""
LLM!WêšI8{

d!WšI†LLMøs„êšI8{(Ž
- LLM!‹(ï
- MnŒÁï  
- !¡ï
- Ïpn“ï
"""

from typing import Optional, Dict, Any


class LLMError(Exception):
    """LLM!Wú@8{"""
    
    def __init__(self, message: str, error_code: Optional[str] = None, details: Optional[Dict[str, Any]] = None):
        """ËLLMï
        
        Args:
            message: ïáo
            error_code: ïã
            details: ïæÅ
        """
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.details = details or {}


class LLMConfigError(LLMError):
    """LLMMnï"""
    pass


class LLMModelError(LLMError):
    """LLM!‹(ï"""
    pass


class LLMAdapterError(LLMError):
    """LLMMhï"""
    pass


class PromptTemplateError(LLMError):
    """Prompt!ï"""
    pass


class VectorStoreError(LLMError):
    """Ïpn“ï"""
    pass


class EmbeddingError(LLMError):
    """‡,Leï"""
    pass


class RAGError(LLMError):
    """RAGŸýï"""
    pass


class LLMNodeError(LLMError):
    """LLM‚¹gLï"""
    pass