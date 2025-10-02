import { Injectable } from '@nestjs/common';
import { Observable, Subscriber } from 'rxjs';

export interface MessageEvent {
  data: string;
}

@Injectable()
export class AppService {
  streamFromUpstream(userMessage: string): Observable<MessageEvent> {
    return new Observable<MessageEvent>((subscriber) => {
      // THE SUBSCRIBER HERE IS BASICALLY THE CLIENT WHICH CONNECTS TO THE UPSTREAM, THE BROWSER
      this.fetchAndStream(subscriber, userMessage);
    });
  }

  private async fetchAndStream(
    subscriber: Subscriber<MessageEvent>,
    userMessage: string,
  ) {
    try {
      const response = await fetch(
        'https://api.groq.com/openai/v1/chat/completions',
        {
          method: 'POST',
          headers: {
            Authorization: `Bearer GROQ_API_KEY`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            model: 'llama-3.3-70b-versatile',
            messages: [{ role: 'user', content: userMessage }],
            stream: true,
          }),
        },
      );

      console.log('Upstream response:', response);

      if (!response.ok) {
        const errorText = await response.text();
        subscriber.error(
          new Error(`Groq API error: ${response.status} - ${errorText}`),
        );
        return;
      }

      if (!response.body) {
        subscriber.error(new Error('No response body from Groq'));
        return;
      }

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';

      while (true) {
        const { done, value } = await reader.read();

        if (done) {
          subscriber.complete();
          break;
        }

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split('\n');

        // Keep the last incomplete line in the buffer
        buffer = lines.pop() || '';

        for (const line of lines) {
          const trimmedLine = line.trim();

          if (trimmedLine === '') continue;

          if (trimmedLine.startsWith('data: ')) {
            const data = trimmedLine.slice(6);

            if (data === '[DONE]') {
              subscriber.complete();
              return;
            }

            try {
              const parsed = JSON.parse(data);
              const content = parsed.choices[0]?.delta?.content;

              if (content) {
                // Send data in the format expected by @Sse() decorator
                subscriber.next({ data: content });
              }
            } catch (e) {
              // Skip invalid JSON - likely incomplete chunk
              console.error('Failed to parse SSE data:', e.message);
            }
          }
        }
      }
    } catch (err) {
      subscriber.error(err);
    }
  }
}
