import "@nodepay/shared/dist/telemetry";
import {
  Inject,
  Body,
  Controller,
  Get,
  HttpCode,
  Module,
  Post,
  Req,
} from "@nestjs/common";
import { Request } from "express";
import { bootstrap, InfrastructureModule, merchant } from "@nodepay/shared";
import { LedgerConsumer, LedgerService } from "./ledger.service";
@Controller()
class LedgerController {
  constructor(@Inject(LedgerService) private readonly ledger: LedgerService) {}
  @Get("balance") balance(@Req() req: Request) {
    return this.ledger.balance(merchant(req));
  }
  @Get("balance/verify") verify(@Req() req: Request) {
    return this.ledger.verify(merchant(req));
  }
  @Post("transactions/payment-succeeded") @HttpCode(200) handle(
    @Body() body: unknown,
  ) {
    return this.ledger.handle(body);
  }
}
@Module({
  imports: [InfrastructureModule],
  controllers: [LedgerController],
  providers: [LedgerService, LedgerConsumer],
})
export class LedgerModule {}
if (require.main === module)
  bootstrap(LedgerModule, "ledger", 4003).catch((error) => {
    console.error(error);
    process.exit(1);
  });
