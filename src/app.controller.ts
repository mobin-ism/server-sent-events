// app.controller.ts (your existing controller - no changes needed)
import { Controller, Query, Sse } from '@nestjs/common';
import { AppService } from './app.service';

@Controller('stream')
export class AppController {
  constructor(private readonly appService: AppService) {}

  @Sse('upstream')
  streamUpstream(@Query('message') message: string) {
    const userMessage = message || 'Hello world';
    const obs = this.appService.streamFromUpstream(userMessage);
    return obs;
  }
}
