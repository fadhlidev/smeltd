"use client";

/**
 * Data Quality & AI Assist page (`/quality`): column profiling, reusable DQ
 * rules & reports, and optional AI assist tools.
 */
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { PageHeader } from "@/features/shell";

import { AiTab } from "./ai-tab";
import { ProfileTab } from "./profile-tab";
import { RulesTab } from "./rules-tab";

/** Main Studio Quality & AI Assist page under `/quality`. */
export function QualityPage() {
  return (
    <>
      <PageHeader title="Quality" />
      <main className="flex flex-1 flex-col gap-6 p-4 md:p-6">
        <Tabs defaultValue="profile" className="flex flex-col gap-4">
          <TabsList className="w-fit">
            <TabsTrigger value="profile">Profile</TabsTrigger>
            <TabsTrigger value="rules">Rules & Reports</TabsTrigger>
            <TabsTrigger value="ai">AI Assist</TabsTrigger>
          </TabsList>
          <TabsContent value="profile">
            <ProfileTab />
          </TabsContent>
          <TabsContent value="rules">
            <RulesTab />
          </TabsContent>
          <TabsContent value="ai">
            <AiTab />
          </TabsContent>
        </Tabs>
      </main>
    </>
  );
}
