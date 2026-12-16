import { PageState } from "@/gen/uc/v1/page_pb";

export function pageStateLabel(state: PageState): string {
  switch (state) {
    case PageState.DRAFT:
      return "Draft";
    case PageState.PUBLISHED:
      return "Published";
    default:
      return "Unknown";
  }
}
