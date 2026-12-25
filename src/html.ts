const HTML_ENTITIES: Record<string, string> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&#39;',
};

// Escape text for use inside HTML content or a quoted attribute
export function escapeHtml(value: string): string {
  return String(value).replace(/[&<>"']/g, (char) => HTML_ENTITIES[char]);
}

// Return an attribute-safe link, or null unless it is an https://github.com/ URL
export function safeGithubUrl(value: string | undefined): string | null {
  if (!value) return null;
  try {
    const url = new URL(value);
    return url.origin === 'https://github.com' ? escapeHtml(url.href) : null;
  } catch {
    return null;
  }
}
