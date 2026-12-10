import { Type } from 'class-transformer';
import {
  IsInt,
  IsOptional,
  IsString,
  Matches,
  Max,
  MaxLength,
  Min,
} from 'class-validator';

export class DashboardWidgetsInput {
  @IsOptional() @IsString() @MaxLength(500) widgets?: string;
}
export class DashboardProjectsInput extends DashboardWidgetsInput {
  @IsOptional() @Type(() => Number) @IsInt() @Min(1) @Max(500) limit?: number;
  @IsOptional() @IsString() @MaxLength(2000) cursor?: string;
}
export class DashboardProjectInput extends DashboardWidgetsInput {
  @IsString() @Matches(/\S/) @MaxLength(500) projectId!: string;
}
