import "@nodepay/shared/dist/telemetry";
import {
  Inject,
  Body,
  Controller,
  HttpCode,
  Module,
  Param,
  Post,
} from "@nestjs/common";
import { bootstrap, Cache, InfrastructureModule } from "@nodepay/shared";
import { AuthService } from "./auth.service";
@Controller("api/v1/auth")
class AuthController {
  constructor(@Inject(AuthService) private readonly auth: AuthService) {}
  @Post("keys") create(@Body() body: unknown) {
    return this.auth.create(body);
  }
  @Post("keys/:id/revoke") @HttpCode(200) revoke(
    @Param("id") id: string,
    @Body() body: unknown,
  ) {
    return this.auth.revoke(id, body);
  }
  @Post("internal/validate") @HttpCode(200) validate(@Body() body: unknown) {
    return this.auth.validate(body);
  }
}
@Module({
  imports: [InfrastructureModule],
  controllers: [AuthController],
  providers: [Cache, AuthService],
})
export class AuthModule {}
if (require.main === module)
  bootstrap(AuthModule, "auth", 4001).catch((error) => {
    console.error(error);
    process.exit(1);
  });
