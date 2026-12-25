<script setup>
import { ElPagination } from 'element-plus/es/components/pagination/index.mjs';

defineProps({
  currentPage: { type: Number, required: true },
  reachablePages: { type: Number, required: true },
  disabled: Boolean,
});
defineEmits(['navigate']);
</script>

<template>
  <!-- Each available page has a cursor. The API does not report a total. -->
  <ElPagination class="cursor-pagination" role="navigation" layout="prev, pager, next" size="small" background hide-on-single-page
    :current-page="currentPage" :page-count="reachablePages" :pager-count="5" :disabled="disabled"
    @update:current-page="$emit('navigate', $event)" />
</template>
