import "@nodepay/shared/dist/telemetry";
import {
  Inject,
  Body,
  Controller,
  Get,
  Module,
  Param,
  Post,
  Req,
  Query,
} from "@nestjs/common";
import { Request } from "express";
import {
  bootstrap,
  Cache,
  InfrastructureModule,
  merchant,
  positive,
  invalid,
} from "@nodepay/shared";
import { PaymentService } from "./payment.service";
@Controller("payments")
class PaymentController {
  constructor(
    @Inject(PaymentService) private readonly payments: PaymentService,
  ) {}
  @Post() create(@Req() req: Request, @Body() body: unknown) {
    return this.payments.create(
      merchant(req),
      body,
      req.header("Idempotency-Key"),
    );
  }
  @Get(":id") get(@Req() req: Request, @Param("id") id: string) {
    return this.payments.get(merchant(req), id);
  }
  @Get() list(
    @Req() req: Request,
    @Query("page") p: unknown,
    @Query("limit") l: unknown,
  ) {
    const id = merchant(req),
      page = positive(p, 1, "page"),
      limit = positive(l, 20, "limit");
    if (limit > 100) invalid("limit must be less than or equal to 100");
    return this.payments.list(id, page, limit);
  }
}
@Module({
  imports: [InfrastructureModule],
  controllers: [PaymentController],
  providers: [Cache, PaymentService],
})
export class PaymentModule {}
if (require.main === module)
  bootstrap(PaymentModule, "payment", 4002).catch((error) => {
    console.error(error);
    process.exit(1);
  });
